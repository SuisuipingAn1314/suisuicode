#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <time.h>
#include <signal.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <fcntl.h>
#include <unistd.h>
#include <pthread.h>

#include <list>

using namespace std;



// 在线客户端信息
typedef struct
{
	int sock_conn;           // 连接套接字
	char ip[16];             // 客户端 IPv4 地址
	unsigned short port;     // 客户端端口号
	time_t online_time;      // 上线时间
	// char user_name[31];   // 用户名
	// ......
} client_info;


list<client_info*> clients;
pthread_rwlock_t lock = PTHREAD_RWLOCK_INITIALIZER;  // 定义读写锁

void* comm_thr(void* arg);



int main()
{
	signal(SIGPIPE, SIG_IGN);
	
	
	// 第 1 步：创建监听套接字
	int sock_listen = socket(AF_INET, SOCK_STREAM, 0);

	if(sock_listen == -1)
	{
		perror("socket");
		exit(EXIT_FAILURE);
	}

	// 开启地址复用属性，以让服务器可以快速重启
	int val = 1;
	setsockopt(sock_listen, SOL_SOCKET, SO_REUSEADDR, &val, sizeof(val));

	// 第 2 步：绑定地址
	struct sockaddr_in myaddr;
	myaddr.sin_family = AF_INET;             // 指定地址家族为 Internet 地址家族
	myaddr.sin_addr.s_addr = INADDR_ANY;     // 指定 IP 地址为本机任意 IP 地址
	//myaddr.sin_addr.s_addr = inet_addr("47.97.81.90");     // 指定 IP 地址为本机某个 IP 地址
	myaddr.sin_port = htons(9000);           // 指定端口号

	if(-1 == bind(sock_listen, (struct sockaddr*)&myaddr, sizeof(myaddr)))
	{
		perror("bind");
		exit(EXIT_FAILURE);
	}

	// 第 3 步：监听
	if(-1 == listen(sock_listen, 10))
	{
		perror("listen");
		exit(EXIT_FAILURE);
	}


	int sock_conn;  // 连接套接字


	/*
	// 指定接收超时时间为 3S
	struct timeval timeout;
	timeout.tv_sec = 3;    // 秒
	timeout.tv_usec = 0;   // 微秒
	*/

	pthread_t tid;
	client_info* pci;
	struct sockaddr_in cli_addr;
	socklen_t addr_len = sizeof(cli_addr);


	while(1)
	{
		// 第 4 步：接收客户端的连接请求
		sock_conn = accept(sock_listen, (struct sockaddr*)&cli_addr, &addr_len);

		if(sock_conn == -1)
		{
			perror("accept");
			break;
		}

		// 设置接收超时
		//setsockopt(sock_conn, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
		
		// 构造线程函数参数，为每个线程维护一份独立的参数
		pci = (client_info*)malloc(sizeof(client_info));

		if(pci == NULL)
		{
			perror("malloc");
			close(sock_conn);
			continue;
		}

		pci->sock_conn = sock_conn;
		strcpy(pci->ip, inet_ntoa(cli_addr.sin_addr));
		pci->port = ntohs(cli_addr.sin_port);
		pci->online_time = time(NULL);

		// 创建一个新线程，负责与当前上线的客户端进行通信

		if(pthread_create(&tid, NULL, comm_thr, pci))
		{
			perror("pthread_create");
			free(pci);
			close(sock_conn);
			continue;
		}
	}

	// 第 7 步：关闭监听套接字
	close(sock_listen);

	return 0;
}



// 通信线程函数
void* comm_thr(void* arg)
{
	client_info* pci = (client_info*)arg;

	pthread_detach(pthread_self());

	pthread_rwlock_wrlock(&lock);
	clients.push_back(pci);
	pthread_rwlock_unlock(&lock);


	printf("Client Online!(%s:%hu)\n", pci->ip, pci->port);


	// 第 5 步：收发数据
	char msg[1025];
	int ret;

	while(1)
	{
		// 接收数据
		ret = recv(pci->sock_conn, msg, sizeof(msg) - 1, 0);

		if(ret <= 0) break;

		msg[ret] = '\0';
		printf("Client(%s:%hu) Say: %s\n", pci->ip, pci->port, msg);
		
		// 将接收到的消息转发给所有在线客户端
		pthread_rwlock_rdlock(&lock);

		for(auto p : clients)
		{
			if(p != pci)
				send(p->sock_conn, msg, ret, 0);
		}

		pthread_rwlock_unlock(&lock);

	}

	// 第 6 步：断开连接（关闭连接套接字）
	close(pci->sock_conn);


	printf("Client Offline!(%s:%hu)\n", pci->ip, pci->port);

	pthread_rwlock_wrlock(&lock);
	clients.remove(pci);
	pthread_rwlock_unlock(&lock);

	free(pci);
	
	pthread_exit(NULL);
}
