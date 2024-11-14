#ifndef __BABBLE_UTILS_H__
#define __BABBLE_UTILS_H__
#include <pthread.h>
/* djb2 hash function */
unsigned long hash(char *str);

/* truncate input string at first line feed (\n), and remove \n */
void str_clean(char* str);

/* convert input string to babble command id */
int str_to_command(char* str, int* ack_req);

/* copy payload of input into output (copy at most size characters) */
int str_to_payload(char* input, char* output, int size);

/* extract key from login ack */
unsigned long parse_login_ack(char* ack_msg);

/* extract nb of followers from follow_count msg */
int parse_fcount_ack(char* ack);

/* generates a delay of random duration */
void random_delay(int activated);

// type for stage 1
typedef struct th_queue_node{
    pthread_t thr;
    int id;
    struct th_queue_node *next;
} th_queue_node;

typedef struct Queue {
    th_queue_node *front;
    th_queue_node *rear;
} th_queue;

th_queue* create_th_queue();
void enqueue(th_queue *q, pthread_t thr, int id);
pthread_t dequeue(th_queue *q);
pthread_t front(th_queue *q);
void delete_node_by_id(th_queue *q, int id);
void destroy_th_queue(th_queue *q);

#endif
