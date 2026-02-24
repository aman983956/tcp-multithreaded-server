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

/* --- Task queue for worker threads --- */
struct task {
    int fd;
    uint32_t events;	//uint32_t unsigned integer 32 bits wide, represents non-negative integer only.
    struct task *next;
};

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

/* helpers */
static void perror_exit(const char *msg) {
    perror(msg);
    exit(EXIT_FAILURE);
}

static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

/* queue functions */
static void queue_init(struct task_queue *q) {
    q->head = q->tail = NULL;
    q->size = 0;
    pthread_mutex_init(&q->lock, NULL);
    pthread_cond_init(&q->cond, NULL);
}

static void queue_push(struct task_queue *q, int fd, uint32_t events) {

	printf("in queue_push()\n");
    struct task *t = malloc(sizeof(*t));
    if (!t) return; // ignore on OOM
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
    printf("\nqueue_pop()\n");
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

/* Remove and close fd safely (also used by workers) */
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
		break; // server shutting down
	}
	    printf("In worker_main() ...\n");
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
                            /* socket would block; re-arm by re-registering EPOLLIN for later */
                            struct epoll_event ev;
                            ev.events = EPOLLIN | EPOLLET;
                            ev.data.fd = fd;
                            if (epoll_ctl(epoll_fd, EPOLL_CTL_MOD, fd, &ev) == -1) {
                                /* if MOD fails, close */
                                close_and_cleanup_fd(fd);
                                closed = 1;
                            }
                            break;
                        } else {
                            closed = 1; break;
                        }
                    }
                    if (closed) break;
                    /* continue reading (edge-triggered) */
                    continue;
                } else if (nread == 0) {
                    /* peer closed connection */
                    closed = 1;
                    break;
                } else {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) {
                        /* no more data; done for now */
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

        /* we ignore EPOLLOUT for simplicity; could be added to resume writes */
    }
    printf("\nworker main function end\n");
    return NULL;
}

/* Accept all incoming connections (non-blocking accept loop) */
static void accept_new_connections(int lfd) {
	printf("into accept_new_conections\n\n");
    while (1) {
	printf("into wile loop of accept_new_conections\n\n");
        struct sockaddr_in in_addr;
        socklen_t in_len = sizeof(in_addr);
        int infd = accept4(lfd, (struct sockaddr*)&in_addr, &in_len, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (infd == -1) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                /* all incoming connections processed */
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

        /* register with epoll */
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

/* Signal handler to stop the server */
static void handle_sigint(int signo) {
    (void)signo;
    running = 0;
    printf("in handle_sigint\n");
    /* wake up workers waiting on cond */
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

    /* create listening socket */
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

    /* spawn worker threads */
    pthread_t *workers = calloc((size_t)num_threads, sizeof(pthread_t));
    if (!workers) perror_exit("calloc workers");
    for (int i = 0; i < num_threads; ++i) {
        if (pthread_create(&workers[i], NULL, worker_main, NULL) != 0) perror_exit("pthread_create");
    }

    printf("server listening on port %d with %d worker threads\n", port, num_threads);

    printf("here is i = %d\n",listen_fd);
    struct epoll_event events[MAX_EVENTS];
	
    while (running) {
        int n = epoll_wait(epoll_fd, events, MAX_EVENTS, 1000); /* 1s timeout so we can react to shutdown */

        if (n == -1) {
		printf("above shutting down ...\n");
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }
        for (int i = 0; i < n; ++i) {
	    printf("\n================\n");
            if (events[i].data.fd == listen_fd) {
		printf("here is i = %d   events.[i].data.fd = %d\n",i,events[i].data.fd);
                accept_new_connections(listen_fd);
                continue;
            }
	    if(events[i].data.fd == 5){
		    printf("\nevents[0].data.fd = %d\nevents[1].data.fd = %d\nevents[2].data.fd = %d\nevents[3].data.fd = %d\n\n",events[0].data.fd, events[1].data.fd, events[2].data.fd, events[3].data.fd);
		}
	    if(events[i].data.fd == 6){
		    printf("\nevents[0].data.fd = %d\nevents[1].data.fd = %d\nevents[2].data.fd = %d\nevents[3].data.fd = %d\n\n",events[0].data.fd, events[1].data.fd, events[2].data.fd, events[3].data.fd);
		}
            int client_fd = events[i].data.fd;
            uint32_t evmask = events[i].events;
	    printf("events = 0x%x\n", events[i].events);
	    printf("here is i = %d   events[i].data.fd = %d\n",i,events[i].data.fd);
            /* push job for worker threads */
            queue_push(&queue, client_fd, evmask);
        }
    }
		printf("above shutting down 2...\n");

    /* shutdown sequence */
    printf("shutting down...\n");

    /* close listening socket */
    if (listen_fd != -1) close(listen_fd);

    /* close remaining fds by iterating queue and broadcasting */
    pthread_mutex_lock(&queue.lock);
    pthread_cond_broadcast(&queue.cond);
    pthread_mutex_unlock(&queue.lock);

    /* join workers */
    for (int i = 0; i < num_threads; ++i) {
        pthread_join(workers[i], NULL);
    }

    free(workers);

    if (epoll_fd != -1) close(epoll_fd);

    /* clean up any remaining tasks */
    struct task *t;
    while ((t = queue_pop(&queue)) != NULL) {
	    printf("In main()'s while loop ...\n");
        close_and_cleanup_fd(t->fd);
        free(t);
    }
	if(t == NULL)
		printf("In main()'s if block()\n");
    pthread_mutex_destroy(&queue.lock);
    pthread_cond_destroy(&queue.cond);

    printf("server exited\n");
    return 0;
}

