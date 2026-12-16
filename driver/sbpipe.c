#include <linux/module.h>
#include <linux/moduleparam.h>
#include <linux/kernel.h>
#include <linux/init.h>
#include <linux/fs.h>
#include <linux/cdev.h>
#include <linux/device.h>
#include <linux/slab.h>
#include <linux/uaccess.h>
#include <linux/mutex.h>
#include <linux/wait.h>
#include <linux/poll.h>

#define DEVICE_NAME "sbpipe"
#define NUM_DEVICES 2
#define MIN_CAPACITY 64
#define DEFAULT_CAPACITY 4096

static int capacity = DEFAULT_CAPACITY;
module_param(capacity, int, 0444);
MODULE_PARM_DESC(capacity, "Ring buffer capacity in bytes (minimum 64)");

struct sbpipe_dev {
	dev_t devt;
	struct cdev cdev;
	struct device *device;
	int minor;

	u8 *buf;
	size_t head;
	size_t count;
	unsigned int nwriters;

	struct mutex lock;
	wait_queue_head_t read_wq;
	wait_queue_head_t write_wq;
};

static dev_t sbpipe_base_devt;
static struct class *sbpipe_class;
static struct sbpipe_dev sbpipe_devs[NUM_DEVICES];

static int sbpipe_open(struct inode *inode, struct file *filp)
{
	struct sbpipe_dev *dev = container_of(inode->i_cdev, struct sbpipe_dev, cdev);
	int ret = stream_open(inode, filp);
	if (ret < 0)
		return ret;

	filp->private_data = dev;

	if (filp->f_mode & FMODE_WRITE) {
		if (mutex_lock_interruptible(&dev->lock))
			return -ERESTARTSYS;
		dev->nwriters++;
		mutex_unlock(&dev->lock);
	}

	return 0;
}

static int sbpipe_release(struct inode *inode, struct file *filp)
{
	struct sbpipe_dev *dev = filp->private_data;

	if (filp->f_mode & FMODE_WRITE) {
		mutex_lock(&dev->lock);
		if (dev->nwriters > 0)
			dev->nwriters--;
		if (dev->nwriters == 0)
			wake_up_interruptible(&dev->read_wq);
		mutex_unlock(&dev->lock);
	}

	return 0;
}

static ssize_t sbpipe_read(struct file *filp, char __user *ubuf, size_t len, loff_t *off)
{
	struct sbpipe_dev *dev = filp->private_data;
	size_t n, first, second, tail;

	if (len == 0)
		return 0;

	if (mutex_lock_interruptible(&dev->lock))
		return -ERESTARTSYS;

	while (dev->count == 0) {
		if (dev->nwriters == 0) {
			mutex_unlock(&dev->lock);
			return 0;
		}
		if (filp->f_flags & O_NONBLOCK) {
			mutex_unlock(&dev->lock);
			return -EAGAIN;
		}
#ifndef SB_BUG
		mutex_unlock(&dev->lock);
#endif

		if (wait_event_interruptible(dev->read_wq,
				READ_ONCE(dev->count) > 0 || READ_ONCE(dev->nwriters) == 0)) {
#ifdef SB_BUG
			mutex_unlock(&dev->lock);
#endif
			return -ERESTARTSYS;
		}

#ifndef SB_BUG
		if (mutex_lock_interruptible(&dev->lock))
			return -ERESTARTSYS;
#endif
	}

	n = min(len, dev->count);
	first = min(n, (size_t)capacity - dev->head);
	second = n - first;

	if (copy_to_user(ubuf, dev->buf + dev->head, first)) {
		mutex_unlock(&dev->lock);
		return -EFAULT;
	}
	if (second > 0 && copy_to_user(ubuf + first, dev->buf, second)) {
		mutex_unlock(&dev->lock);
		return -EFAULT;
	}

	dev->head = (dev->head + n) % (size_t)capacity;
	dev->count -= n;
	tail = (dev->head + dev->count) % (size_t)capacity;
	(void)tail;

	mutex_unlock(&dev->lock);
	wake_up_interruptible(&dev->write_wq);
	return (ssize_t)n;
}

static ssize_t sbpipe_write(struct file *filp, const char __user *ubuf, size_t len, loff_t *off)
{
	struct sbpipe_dev *dev = filp->private_data;
	size_t need, n, free_space, write_pos, first, second;

	if (len == 0)
		return 0;

	need = (len <= 64) ? len : 1;

	if (mutex_lock_interruptible(&dev->lock))
		return -ERESTARTSYS;

	while ((size_t)capacity - dev->count < need) {
		if (filp->f_flags & O_NONBLOCK) {
			mutex_unlock(&dev->lock);
			return -EAGAIN;
		}
		mutex_unlock(&dev->lock);

		if (wait_event_interruptible(dev->write_wq,
				(size_t)capacity - READ_ONCE(dev->count) >= need))
			return -ERESTARTSYS;

		if (mutex_lock_interruptible(&dev->lock))
			return -ERESTARTSYS;
	}

	free_space = (size_t)capacity - dev->count;
	n = min(len, free_space);
	write_pos = (dev->head + dev->count) % (size_t)capacity;
	first = min(n, (size_t)capacity - write_pos);
	second = n - first;

	if (copy_from_user(dev->buf + write_pos, ubuf, first)) {
		mutex_unlock(&dev->lock);
		return -EFAULT;
	}
	if (second > 0 && copy_from_user(dev->buf, ubuf + first, second)) {
		mutex_unlock(&dev->lock);
		return -EFAULT;
	}

	dev->count += n;
	mutex_unlock(&dev->lock);
	wake_up_interruptible(&dev->read_wq);
	return (ssize_t)n;
}

static __poll_t sbpipe_poll(struct file *filp, struct poll_table_struct *wait)
{
	struct sbpipe_dev *dev = filp->private_data;
	__poll_t mask = 0;

	poll_wait(filp, &dev->read_wq, wait);
	poll_wait(filp, &dev->write_wq, wait);

	mutex_lock(&dev->lock);
	if (READ_ONCE(dev->count) > 0)
		mask |= EPOLLIN | EPOLLRDNORM;
	if (READ_ONCE(dev->count) < (size_t)capacity)
		mask |= EPOLLOUT | EPOLLWRNORM;
	mutex_unlock(&dev->lock);

	return mask;
}

static const struct file_operations sbpipe_fops = {
	.owner = THIS_MODULE,
	.open = sbpipe_open,
	.release = sbpipe_release,
	.read = sbpipe_read,
	.write = sbpipe_write,
	.poll = sbpipe_poll,
	.llseek = noop_llseek,
};

static void sbpipe_cleanup_devices(int count)
{
	int i;
	for (i = 0; i < count; i++) {
		if (!IS_ERR_OR_NULL(sbpipe_devs[i].device))
			device_destroy(sbpipe_class, sbpipe_devs[i].devt);
		cdev_del(&sbpipe_devs[i].cdev);
		kfree(sbpipe_devs[i].buf);
		sbpipe_devs[i].buf = NULL;
	}
}

static int __init sbpipe_init(void)
{
	int ret, i;

	if (capacity < MIN_CAPACITY) {
		pr_err("sbpipe: capacity must be >= %d\n", MIN_CAPACITY);
		return -EINVAL;
	}

	ret = alloc_chrdev_region(&sbpipe_base_devt, 0, NUM_DEVICES, DEVICE_NAME);
	if (ret < 0)
		return ret;

	sbpipe_class = class_create(DEVICE_NAME);
	if (IS_ERR(sbpipe_class)) {
		ret = PTR_ERR(sbpipe_class);
		unregister_chrdev_region(sbpipe_base_devt, NUM_DEVICES);
		return ret;
	}

	for (i = 0; i < NUM_DEVICES; i++) {
		struct sbpipe_dev *dev = &sbpipe_devs[i];
		memset(dev, 0, sizeof(*dev));
		dev->minor = i;
		dev->devt = MKDEV(MAJOR(sbpipe_base_devt), i);
		mutex_init(&dev->lock);
		init_waitqueue_head(&dev->read_wq);
		init_waitqueue_head(&dev->write_wq);

		dev->buf = kzalloc((size_t)capacity, GFP_KERNEL);
		if (!dev->buf) {
			ret = -ENOMEM;
			sbpipe_cleanup_devices(i);
			class_destroy(sbpipe_class);
			unregister_chrdev_region(sbpipe_base_devt, NUM_DEVICES);
			return ret;
		}

		cdev_init(&dev->cdev, &sbpipe_fops);
		dev->cdev.owner = THIS_MODULE;
		ret = cdev_add(&dev->cdev, dev->devt, 1);
		if (ret < 0) {
			kfree(dev->buf);
			sbpipe_cleanup_devices(i);
			class_destroy(sbpipe_class);
			unregister_chrdev_region(sbpipe_base_devt, NUM_DEVICES);
			return ret;
		}

		dev->device = device_create(sbpipe_class, NULL, dev->devt, NULL, "%s%d", DEVICE_NAME, i);
		if (IS_ERR(dev->device)) {
			ret = PTR_ERR(dev->device);
			cdev_del(&dev->cdev);
			kfree(dev->buf);
			sbpipe_cleanup_devices(i);
			class_destroy(sbpipe_class);
			unregister_chrdev_region(sbpipe_base_devt, NUM_DEVICES);
			return ret;
		}
	}

	pr_info("sbpipe: loaded with major %d, capacity %d\n", MAJOR(sbpipe_base_devt), capacity);
	return 0;
}

static void __exit sbpipe_exit(void)
{
	sbpipe_cleanup_devices(NUM_DEVICES);
	class_destroy(sbpipe_class);
	unregister_chrdev_region(sbpipe_base_devt, NUM_DEVICES);
	pr_info("sbpipe: unloaded\n");
}

module_init(sbpipe_init);
module_exit(sbpipe_exit);

MODULE_LICENSE("GPL");
MODULE_AUTHOR("Student");
MODULE_DESCRIPTION("sbpipe character device driver");
