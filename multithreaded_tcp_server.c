#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <ctype.h>
#include <signal.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/epoll.h>
#include <pthread.h>
#define MAX_EVENTS 64
#define BACKLOG 128
#define BUF_SIZE 4096

struct task {
    int fd;
    uint32_t events;	
    struct task *next;
};
int count = 0;
struct task_queue {
    struct task *head;
    struct task *tail;
    pthread_mutex_t lock;
    pthread_cond_t  cond;
    int size;
} queue;

static int epoll_fd = -1;
static int listen_fd = -1;
static volatile sig_atomic_t running = 1;

static void perror_exit(const char *msg) {
    perror(msg);
    exit(EXIT_FAILURE);
}

static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static void queue_init(struct task_queue *q) {
    q->head = q->tail = NULL;
    q->size = 0;
    pthread_mutex_init(&q->lock, NULL);
    pthread_cond_init(&q->cond, NULL);
}

static void queue_push(struct task_queue *q, int fd, uint32_t events) {

	printf("in queue_push()\n");
    struct task *t = malloc(sizeof(*t));
    if (!t) return; 
    t->fd = fd;
    t->events = events;
    t->next = NULL;

    pthread_mutex_lock(&q->lock);
    if (!q->tail) {
	q->head = q->tail = t;
    } else { 
	q->tail->next = t; 
	q->tail = t; 
    }
    q->size++;
    pthread_cond_signal(&q->cond);
    pthread_mutex_unlock(&q->lock);
}

static struct task *queue_pop(struct task_queue *q) {

    pthread_mutex_lock(&q->lock);
    while (q->head == NULL && running) {
        pthread_cond_wait(&q->cond, &q->lock);
    }
    if (!running && q->head == NULL) {
        pthread_mutex_unlock(&q->lock);
        return NULL;
    }
    struct task *t = q->head;
    q->head = t->next;
    if (!q->head) q->tail = NULL;
    q->size--;
    pthread_mutex_unlock(&q->lock);
    return t;
}

static void close_and_cleanup_fd(int fd) {
    if (fd < 0) return;
    if (epoll_fd >= 0) {
        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
    }
    close(fd);
}

/* Worker thread function */
static void *worker_main(void *arg) {
    (void)arg;
    printf("\nworker main function\n");
    while (running) {
        struct task *t = queue_pop(&queue);
        if (!t) { 
		break; 
	}
        int fd = t->fd;
        uint32_t events = t->events;
        free(t);

        if (events & (EPOLLHUP | EPOLLERR)) {
            close_and_cleanup_fd(fd);
            continue;
        }

        if (events & EPOLLIN) {
            char buf[BUF_SIZE];
            ssize_t nread;
            int closed = 0;
            while (1) {
                nread = recv(fd, buf, sizeof(buf), 0);
                if (nread > 0) {
                    /* process: uppercase then echo back */
                    for (ssize_t i = 0; i < nread; ++i) 
			buf[i] = (char) toupper((unsigned char)buf[i]);
                    ssize_t to_write = nread;
                    ssize_t written = 0;
                    while (written < to_write) {
                        ssize_t nw = send(fd, buf + written, to_write - written, 0);
                        if (nw >= 0) {
                            written += nw;
                        } else if (errno == EINTR) {
                            continue;
                        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
                            struct epoll_event ev;
                            ev.events = EPOLLIN | EPOLLET;
                            ev.data.fd = fd;
                            if (epoll_ctl(epoll_fd, EPOLL_CTL_MOD, fd, &ev) == -1) {
                                close_and_cleanup_fd(fd);
                                closed = 1;
                            }
                            break;
                        } else {
                            closed = 1; break;
                        }
                    }
                    if (closed) break;
                    continue;
                } else if (nread == 0) {
                    closed = 1;
                    break;
                } else {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) {
                        break;
                    } else if (errno == EINTR) {
                        continue;
                    } else {
                        closed = 1; break;
                    }
                }
            }
            if (closed) {
                close_and_cleanup_fd(fd);
            }
        }

    }
    return NULL;
}

/* Accept all incoming connections (non-blocking accept loop) */
static void accept_new_connections(int lfd) {
    while (1) {
        struct sockaddr_in in_addr;
        socklen_t in_len = sizeof(in_addr);
        int infd = accept4(lfd, (struct sockaddr*)&in_addr, &in_len, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (infd == -1) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            } else if (errno == EINTR) {
                continue;
            } else {
                perror("accept");
                break;
            }
        }

        char addrstr[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &in_addr.sin_addr, addrstr, sizeof(addrstr));
        printf("accepted %d from %s:%d\n", infd, addrstr, ntohs(in_addr.sin_port));

        struct epoll_event ev;
        ev.events = EPOLLIN | EPOLLET | EPOLLRDHUP;
        ev.data.fd = infd;
        if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, infd, &ev) == -1) {
            perror("epoll_ctl: add");
            close(infd);
            continue;
        }
    }
}

static void handle_sigint(int signo) {
    (void)signo;
    running = 0;
    pthread_mutex_lock(&queue.lock);
    pthread_cond_broadcast(&queue.cond);
    pthread_mutex_unlock(&queue.lock);
}

/*
 * Both arguments char *argv[] & char **argv same in main()
 * int main(int argc, char *argv[]) {
 * int main(int argc, char **argv) {
 *
 */

 int main(int argc, char **argv) {

    if (argc < 3) {
        fprintf(stderr, "Usage: %s <port> <num_threads>\n", argv[0]);
        return EXIT_FAILURE;
    }

    int port = atoi(argv[1]);
    int num_threads = atoi(argv[2]);
    if (port <= 0 || num_threads <= 0) {
        fprintf(stderr, "invalid arguments\n");
        return EXIT_FAILURE;
    }

    signal(SIGINT, handle_sigint);

    queue_init(&queue);

    listen_fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (listen_fd == -1) 
	perror_exit("socket");

    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);

    if (bind(listen_fd, (struct sockaddr*)&addr, sizeof(addr)) == -1) perror_exit("bind");
    if (listen(listen_fd, BACKLOG) == -1) perror_exit("listen");

    epoll_fd = epoll_create1(0);
    if (epoll_fd == -1) perror_exit("epoll_create1");

    struct epoll_event ev;
    ev.events = EPOLLIN;
    ev.data.fd = listen_fd;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &ev) == -1) perror_exit("epoll_ctl: listen_fd");

    pthread_t *workers = calloc((size_t)num_threads, sizeof(pthread_t));
    if (!workers) perror_exit("calloc workers");
    for (int i = 0; i < num_threads; ++i) {
        if (pthread_create(&workers[i], NULL, worker_main, NULL) != 0) perror_exit("pthread_create");
    }

    printf("server listening on port %d with %d worker threads\n", port, num_threads);

    struct epoll_event events[MAX_EVENTS];
	
    while (running) {
        int n = epoll_wait(epoll_fd, events, MAX_EVENTS, 1000); 

        if (n == -1) {
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }
        for (int i = 0; i < n; ++i) {
            if (events[i].data.fd == listen_fd) {
                accept_new_connections(listen_fd);
                continue;
            }
            int client_fd = events[i].data.fd;
            uint32_t evmask = events[i].events;
            queue_push(&queue, client_fd, evmask);
        }
    }

    printf("shutting down...\n");

    if (listen_fd != -1) close(listen_fd);

    pthread_mutex_lock(&queue.lock);
    pthread_cond_broadcast(&queue.cond);
    pthread_mutex_unlock(&queue.lock);

    for (int i = 0; i < num_threads; ++i) {
        pthread_join(workers[i], NULL);
    }

    free(workers);

    if (epoll_fd != -1) close(epoll_fd);

    struct task *t;
    while ((t = queue_pop(&queue)) != NULL) {
        close_and_cleanup_fd(t->fd);
        free(t);
    }
    pthread_mutex_destroy(&queue.lock);
    pthread_cond_destroy(&queue.cond);

    printf("server exited\n");
    return 0;
}

