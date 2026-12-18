#ifndef CLIENT_INTERRUPT_H
#define CLIENT_INTERRUPT_H

/* installs a sigint handler that writes to a pipe, returns the read end for poll or -1 with errno */
int interrupt_init(void);

/* empties the pipe after poll reports it readable, returns 1 if ctrl+c was pressed since the last call */
int interrupt_take(int fd);

#endif
