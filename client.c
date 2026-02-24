/*
 * tcp_client.c
 *
 * Simple TCP client to communicate with multithreaded_tcp_server.c
 *
 * Usage: ./tcp_client <server_ip> <port>
 * Then type messages to send. The server will echo them back (uppercased).
 * Type 'quit' or press Ctrl+D to exit.
 *
 * Build: gcc -Wall -Wextra -O2 tcp_client.c -o client
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netinet/in.h>

#define BUF_SIZE 4096

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <server_ip> <port>\n", argv[0]);
        return EXIT_FAILURE;
    }

    const char *server_ip = argv[1];
    int port = atoi(argv[2]);

    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        perror("socket");
        return EXIT_FAILURE;
    }

    struct sockaddr_in serv_addr;
    memset(&serv_addr, 0, sizeof(serv_addr));
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port = htons(port);
    if (inet_pton(AF_INET, server_ip, &serv_addr.sin_addr) <= 0) {
        perror("inet_pton");
        close(sock);
        return EXIT_FAILURE;
    }

    printf("Connecting to %s:%d...\n", server_ip, port);
    if (connect(sock, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0) {
        perror("connect");
        close(sock);
        return EXIT_FAILURE;
    }

    printf("Connected. Type messages (type 'quit' to exit):\n");

    char send_buf[BUF_SIZE];
    char recv_buf[BUF_SIZE];

    while (1) {
        printf("> ");
        fflush(stdout);
        if (!fgets(send_buf, sizeof(send_buf), stdin)) {
            printf("\nEOF detected, closing.\n");
            break;
        }

        if (strncmp(send_buf, "quit", 4) == 0) {
            printf("Goodbye!\n");
            break;
        }

        size_t len = strlen(send_buf);
        if (send_buf[len - 1] == '\n') send_buf[len - 1] = '\0';

        ssize_t sent = send(sock, send_buf, strlen(send_buf), 0);
        if (sent < 0) {
            perror("send");
            break;
        }

        ssize_t received = recv(sock, recv_buf, sizeof(recv_buf) - 1, 0);
        if (received < 0) {
            perror("recv");
            break;
        } else if (received == 0) {
            printf("Server closed connection.\n");
            break;
        }

        recv_buf[received] = '\0';
        printf("Server: %s\n", recv_buf);
    }

    close(sock);
    return 0;
}

