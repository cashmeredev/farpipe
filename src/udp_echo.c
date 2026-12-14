/**
 * Title : echo server
 * Name : Aditya Pratap Singh Rajput
 * Subject : Network Protocols And Programming using C
 *
 * */
#include<stdio.h>
#include<stdlib.h>
#include<sys/types.h>
#include<sys/socket.h>
#include<netinet/in.h>
#include<unistd.h>
// time

#define MAXLINE 65507

int main(int argc, char **argv){

  if (argc != 2)
  {
    fprintf(stderr, "Usage: %s <port>", argv[0]);
    return 1;
  }

  in_port_t port = (in_port_t)atoi(argv[1]);
  int socketDescriptor = socket(AF_INET, SOCK_DGRAM, 0);
  int number;
  socklen_t addressLength;
  char message[MAXLINE];

  struct sockaddr_in  serverAddress, clientAddress;
  serverAddress.sin_family = AF_INET;
  serverAddress.sin_addr.s_addr = INADDR_ANY;
  serverAddress.sin_port = htons(port);

  bind(socketDescriptor, (struct sockaddr*)&serverAddress, sizeof(serverAddress));

  printf("\nServer Started ...\n");

  while(1){
    printf("\n");
    addressLength = sizeof(clientAddress);

    number = (int)recvfrom(socketDescriptor, message, MAXLINE, 0,
                           (struct sockaddr*)&clientAddress, &addressLength);

    printf("\n Client's Message: %s ",message);

    if(number<6)
      perror("send error");

    sendto(socketDescriptor, message, (size_t)number, 0,
           (struct sockaddr*)&clientAddress, addressLength);
  }
  return 0;
}
