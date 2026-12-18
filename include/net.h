#ifndef NET_H
#define NET_H

#include <pthread.h>
#include "protocol.h"

int net_init(void);
int send_message(int fd, const Message *message, pthread_mutex_t *send_lock);
int recv_message(int fd, Message *message);

#endif
