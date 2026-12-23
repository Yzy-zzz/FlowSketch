// Run under the project lock. No listening socket or configurable destination.
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <poll.h>
#include <unistd.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <cerrno>

static bool handoff(int control) {
    int fd=socket(AF_INET,SOCK_STREAM|SOCK_CLOEXEC|SOCK_NONBLOCK,0);
    if (fd<0) return false;
    sockaddr_in a{};
    a.sin_family=AF_INET;
    a.sin_port=htons(9092);
    a.sin_addr.s_addr=inet_addr("10.26.22.71");
    int rc=connect(fd,reinterpret_cast<sockaddr *>(&a),sizeof(a));
    pollfd p{fd,POLLOUT,0};
    int err=0;
    socklen_t len=sizeof(err);
    if (rc && (errno!=EINPROGRESS || poll(&p,1,2000)!=1 ||
        getsockopt(fd,SOL_SOCKET,SO_ERROR,&err,&len) || err)) {
        close(fd);
        return send(control,"E",1,MSG_NOSIGNAL)==1;
    }
    char c='K';
    iovec io{&c,1};
    alignas(cmsghdr) char rights[CMSG_SPACE(sizeof(fd))]={};
    msghdr msg{};
    msg.msg_iov=&io;
    msg.msg_iovlen=1;
    msg.msg_control=rights;
    msg.msg_controllen=sizeof(rights);
    auto h=CMSG_FIRSTHDR(&msg);
    h->cmsg_level=SOL_SOCKET;
    h->cmsg_type=SCM_RIGHTS;
    h->cmsg_len=CMSG_LEN(sizeof(fd));
    memcpy(CMSG_DATA(h),&fd,sizeof(fd));
    bool ok=sendmsg(control,&msg,MSG_NOSIGNAL)==1;
    close(fd);
    return ok;
}

int main(int argc,char **argv) {
    int pair[2];
    char host[256]={},cwd[4096]={},ns[128]={};
    // workspace.sh exports the checked container identity and physical project root.
    const char *root = getenv("FLOWSKETCH_ROOT");
    const char *expected_host = getenv("FLOWSKETCH_CONTAINER_HOST");
    if (!root || !*root) root = "/home/yzy/flowsketch";
    if (!expected_host || !*expected_host) expected_host = "yzy_flowsketch";
    if (argc!=2 || access("/.dockerenv",F_OK) || gethostname(host,255) ||
        strcmp(host,expected_host) || !getcwd(cwd,sizeof(cwd)) || root[0]!='/' ||
        std::string(cwd).find(std::string(root)+"/wire/direct.")!=0 || !getenv("FLOWSKETCH_WIRE_NODE") ||
        !getenv("FLOWSKETCH_WIRE_OBS") || readlink("/proc/self/ns/net",ns,127)<=0 ||
        socketpair(AF_UNIX,SOCK_SEQPACKET,0,pair)) return 1;
    pid_t child=fork();
    if (child<0) return 1;
    if (!child) {
        close(pair[0]);
        char fd[32];
        snprintf(fd,sizeof(fd),"%d",pair[1]);
        if (setenv("FLOWSKETCH_BROKER_FD",fd,1)) _exit(1);
        execlp("unshare","unshare","-ni","setpriv","--bounding-set=-all,+net_raw","--no-new-privs",
            "bash","-ec","test \"$(readlink /proc/self/ns/net)\" != \"$1\"; "
            "test \"$(tail -n+3 /proc/net/dev | cut -d: -f1 | xargs)\" = lo; "
            "echo isolated=$(readlink /proc/self/ns/net); exec timeout -k 3 75 ./sapp -d -r \"$2\"",
            "isolated",ns,argv[1],nullptr);
        _exit(1);
    }
    close(pair[1]);
    char c;
    while (recv(pair[0],&c,1,0)==1 && c=='K' && handoff(pair[0])) {}
    close(pair[0]);
    int status;
    return waitpid(child,&status,0)==child && WIFEXITED(status) ? WEXITSTATUS(status) : 1;
}
