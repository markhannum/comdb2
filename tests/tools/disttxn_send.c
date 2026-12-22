/* Send one raw DISTTXN message (as a coordinator or participant would) and print the rcode */

#include <arpa/inet.h>
#include <netdb.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include <sqlquery.pb-c.h>
#include <sqlresponse.pb-c.h>

struct newsqlheader {
    int type;
    int compression;
    int state;
    int length;
};

static int xread(int fd, void *buf, size_t len)
{
    size_t got = 0;
    while (got < len) {
        ssize_t n = read(fd, (char *)buf + got, len - got);
        if (n <= 0)
            return -1;
        got += n;
    }
    return 0;
}

int main(int argc, char **argv)
{
    if (argc != 6) {
        fprintf(stderr, "usage: %s <host> <port> <dbname> <op: commit|abort|discard|heartbeat> <txnid>\n", argv[0]);
        return 2;
    }
    const char *host = argv[1], *port = argv[2], *op = argv[4];
    char *dbname = argv[3], *txnid = argv[5];
    unsigned int operation;
    if (strcmp(op, "commit") == 0)
        operation = CDB2_DIST__COMMIT;
    else if (strcmp(op, "abort") == 0)
        operation = CDB2_DIST__ABORT;
    else if (strcmp(op, "discard") == 0)
        operation = CDB2_DIST__DISCARD;
    else if (strcmp(op, "heartbeat") == 0)
        operation = CDB2_DIST__HEARTBEAT;
    else {
        fprintf(stderr, "unknown op %s\n", op);
        return 2;
    }

    struct addrinfo hints = {0}, *res;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, port, &hints, &res) != 0) {
        fprintf(stderr, "cannot resolve %s:%s\n", host, port);
        return 1;
    }
    int fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (fd < 0 || connect(fd, res->ai_addr, res->ai_addrlen) != 0) {
        perror("connect");
        return 1;
    }
    freeaddrinfo(res);

    CDB2QUERY query = CDB2__QUERY__INIT;
    CDB2DISTTXN dist = CDB2__DISTTXN__INIT;
    CDB2DISTTXN__Disttxn d = CDB2__DISTTXN__DISTTXN__INIT;
    d.operation = operation;
    d.txnid = txnid;
    d.name = dbname;
    d.tier = "default";
    dist.dbname = dbname;
    dist.disttxn = &d;
    query.disttxn = &dist;

    size_t len = cdb2__query__get_packed_size(&query);
    unsigned char *buf = malloc(len);
    cdb2__query__pack(&query, buf);
    struct newsqlheader hdr = {.type = htonl(CDB2_REQUEST_TYPE__CDB2QUERY), .length = htonl(len)};
    if (write(fd, "newsql\n", 7) != 7 || write(fd, &hdr, sizeof(hdr)) != sizeof(hdr) ||
        write(fd, buf, len) != (ssize_t)len) {
        perror("write");
        return 1;
    }
    free(buf);

    if (xread(fd, &hdr, sizeof(hdr)) != 0) {
        fprintf(stderr, "no response\n");
        return 1;
    }
    len = ntohl(hdr.length);
    if (ntohl(hdr.type) != RESPONSE_HEADER__DISTTXN_RESPONSE) {
        fprintf(stderr, "unexpected response type %d\n", ntohl(hdr.type));
        return 1;
    }
    buf = malloc(len ? len : 1);
    if (xread(fd, buf, len) != 0) {
        fprintf(stderr, "short response\n");
        return 1;
    }
    CDB2DISTTXNRESPONSE *r = cdb2__disttxnresponse__unpack(NULL, len, buf);
    if (!r) {
        fprintf(stderr, "cannot unpack response\n");
        return 1;
    }
    printf("rcode %d\n", r->rcode);
    cdb2__disttxnresponse__free_unpacked(r, NULL);
    free(buf);
    close(fd);
    return 0;
}
