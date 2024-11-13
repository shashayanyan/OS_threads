#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <errno.h>
#include <string.h>
#include <sys/types.h>
#include <time.h>
#include <assert.h>
#include <pthread.h>

#include "babble_server.h"
#include "babble_types.h"
#include "babble_utils.h"
#include "babble_communication.h"
#include "babble_server_answer.h"
#include "fastrand.h"

/* to activate random delays in the processing of messages */
int random_delay_activated;


static void display_help(char *exec)
{
    printf("Usage: %s -p port_number -r [activate_random_delays]\n", exec);
}


static int parse_command(char* str, command_t *cmd)
{
    char *name = NULL;
    
    /* start by cleaning the input */
    str_clean(str);
    
    /* get command id */
    cmd->cid=str_to_command(str, &cmd->answer_expected);
    
    switch(cmd->cid){
    case LOGIN:
        if(str_to_payload(str, cmd->msg, BABBLE_ID_SIZE)){
            name = get_name_from_key(cmd->key);
            fprintf(stderr,"Error from [%s]-- invalid LOGIN -> %s\n", name, str);
            free(name);
            return -1;
        }
        break;
    case PUBLISH:
        if(str_to_payload(str, cmd->msg, BABBLE_PUBLICATION_SIZE)){
            name = get_name_from_key(cmd->key);
            fprintf(stderr,"Warning from [%s]-- invalid PUBLISH -> %s\n", name, str);
            free(name);
            return -1;
        }
        break;
    case FOLLOW:
        if(str_to_payload(str, cmd->msg, BABBLE_ID_SIZE)){
            name = get_name_from_key(cmd->key);
            fprintf(stderr,"Warning from [%s]-- invalid FOLLOW -> %s\n", name, str);
            free(name);
            return -1;
        }
        break;
    case TIMELINE:
        cmd->msg[0]='\0';
        break;
    case FOLLOW_COUNT:
        cmd->msg[0]='\0';
        break;
    case RDV:
        cmd->msg[0]='\0';
        break;    
    default:
        name = get_name_from_key(cmd->key);
        fprintf(stderr,"Error from [%s]-- invalid client command -> %s\n", name, str);
        free(name);
        return -1;
    }

    return 0;
}


/* processes the command and eventually generates an answer */
static int process_command(command_t *cmd, answer_t **answer)
{
    int res=0;

    switch(cmd->cid){
    case LOGIN:
        res = run_login_command(cmd, answer);
        break;
    case PUBLISH:
        random_delay(random_delay_activated);
        res = run_publish_command(cmd, answer);
        break;
    case FOLLOW:
        random_delay(random_delay_activated);
        res = run_follow_command(cmd, answer);
        break;
    case TIMELINE:
        random_delay(random_delay_activated);
        res = run_timeline_command(cmd, answer);
        break;
    case FOLLOW_COUNT:
        res = run_fcount_command(cmd, answer);
        break;
    case RDV:
        res = run_rdv_command(cmd, answer);
        break;
    case UNREGISTER:
        res = unregisted_client(cmd);
        *answer = NULL;
        break;
    default:
        fprintf(stderr,"Error -- Unknown command id\n");
        return -1;
    }

    if(res){
        fprintf(stderr,"Error -- Failed to run command ");
        display_command(cmd, stderr);
    }

    return res;
}

// definitions for stage 1
#define THREAD_POOL_SIZE 10
#define TASK_QUEUE_SIZE 100
// ////////////////////////////////////


// variables for stage 1
typedef struct {
    int client_socket;
} babble_task_t;

babble_task_t task_queue[TASK_QUEUE_SIZE];
int queue_front = 0, queue_rear = 0;
pthread_mutex_t queue_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t queue_cond = PTHREAD_COND_INITIALIZER;
pthread_t thread_pool[THREAD_POOL_SIZE];
// //////////////////////////////////////

// client handler function for the worker threads to call in stage 1
void handle_client(int client_socket) {
    char* recv_buff = NULL;
    int recv_size = 0;
    unsigned long client_key = 0;
    command_t* cmd;
    answer_t* answer = NULL;

    // Receive and process LOGIN command
    if ((recv_size = network_recv(client_socket, (void**)&recv_buff)) < 0) {
        fprintf(stderr, "Error -- recv from client\n");
        close(client_socket);
        return;
    }

    cmd = new_command(0);
    if (parse_command(recv_buff, cmd) == -1 || cmd->cid != LOGIN) {
        fprintf(stderr, "Error -- in LOGIN message\n");
        close(client_socket);
        free(cmd);
        return;
    }

    cmd->sock = client_socket;

    if (process_command(cmd, &answer) == -1) {
        fprintf(stderr, "Error -- in LOGIN\n");
        close(client_socket);
        free(cmd);
        return;
    }

    send_answer_to_client(answer);
    free_answer(answer);
    client_key = cmd->key;
    free(recv_buff);
    free(cmd);

    // Loop on client commands
    while ((recv_size = network_recv(client_socket, (void**)&recv_buff)) > 0) {
        cmd = new_command(client_key);
        if (parse_command(recv_buff, cmd) == -1) {
            fprintf(stderr, "Warning: unable to parse message from client\n");
            notify_parse_error(cmd, recv_buff, &answer);
        } else {
            process_command(cmd, &answer);
            send_answer_to_client(answer);
            free_answer(answer);
        }
        free(recv_buff);
        free(cmd);
    }
    close(client_socket);
}
// //////////////////////////////////////////////////////////////////////////////////////

// create worker thread functions for stage 1

void* worker_thread(void* arg) {
    while (1) {
        // Wait for task
        pthread_mutex_lock(&queue_lock);
        while (queue_front == queue_rear) {
            pthread_cond_wait(&queue_cond, &queue_lock);
        }

        // get the task 
        babble_task_t task = task_queue[queue_front];
        queue_front = (queue_front + 1) % TASK_QUEUE_SIZE;
        pthread_mutex_unlock(&queue_lock);

        // Processing 
        handle_client(task.client_socket);
    }
    return NULL;
}

// //////////////////////////////////////////////////////////////////////////////////////





int main(int argc, char *argv[])
{
    int sockfd, newsockfd;
    int portno=BABBLE_PORT;
    
    int opt;
    int nb_args=1;

    char* recv_buff=NULL;
    int recv_size=0;
    
    unsigned long client_key=0;
    char client_name[BABBLE_ID_SIZE+1];

    command_t *cmd;
    answer_t *answer=NULL;

    // initialize worker threads of threadpool for stage 1
    for (int i = 0; i < THREAD_POOL_SIZE; ++i) {
        pthread_create(&thread_pool[i], NULL, worker_thread, NULL);
    }
    // //////////////////////////////////////
    
    while ((opt = getopt (argc, argv, "+hp:r")) != -1){
        switch (opt){
        case 'p':
            portno = atoi(optarg);
            nb_args+=2;
            break;
        case 'r':
            random_delay_activated=1;
            nb_args+=1;
            break;
        case 'h':
        case '?':
        default:
            display_help(argv[0]);
            return -1;
        }
    }
    
    if(nb_args != argc){
        display_help(argv[0]);
        return -1;
    }

    server_data_init();
    
    if((sockfd = server_connection_init(portno)) == -1){
        return -1;
    }

    printf("Babble server bound to port %d\n", portno);    

    /* seed for the per-thread random number generator */
    fastRandomSetSeed(time(NULL)+pthread_self()*100);

    /* main server loop */
    // new while loop for stage 1
    while (1) {
        if ((newsockfd = server_connection_accept(sockfd)) == -1) {
            return -1;
        }

        pthread_mutex_lock(&queue_lock);
        task_queue[queue_rear].client_socket = newsockfd;
        queue_rear = (queue_rear + 1) % TASK_QUEUE_SIZE;
        pthread_cond_signal(&queue_cond);
        pthread_mutex_unlock(&queue_lock);
    }
    // ////////////////////////////////////////////////////////
    
    close(sockfd);
    return 0;
}
