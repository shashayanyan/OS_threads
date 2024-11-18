#include <stdio.h>
#include <string.h>
#include <pthread.h>
#include "babble_registration.h"

client_bundle_t *registration_table[MAX_CLIENT];
int nb_registered_clients;

//mtx1 and cnd1 are used to implement mutual exclusion between writers
pthread_mutex_t mtx1=PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t cnd1=PTHREAD_COND_INITIALIZER;

//cnd2 and writer are used to prevent access by readers while a writer is in the CS
pthread_cond_t cnd2=PTHREAD_COND_INITIALIZER;
pthread_mutex_t writer=PTHREAD_MUTEX_INITIALIZER;

//the state of the CS is wether READING, WRITING or IDLE
state_t state=IDLE;
int nb_readers=0;

void registration_init(void)
{
    nb_registered_clients=0;

    memset(registration_table, 0, MAX_CLIENT * sizeof(client_bundle_t*));
}

client_bundle_t* registration_lookup(unsigned long key)
{

    //while the state is writing, the reader should wait
    pthread_mutex_lock(&writer);
    while(state==WRITING)
        pthread_cond_wait(&cnd2,&writer);
    
    state=READING;
    nb_readers++;
    pthread_mutex_unlock(&writer);
    //once a reader have access to CS, there is no lock hold which means all readers can access to the CS. However, 
    //since the state is READING, no writers can access to the CS


    printf("reader in\n");
    int i=0;
    client_bundle_t *c = NULL;

    for(i=0; i< nb_registered_clients; i++){
        if(registration_table[i]->key == key){
            c = registration_table[i];
            break;
        }
    }

    
    pthread_mutex_lock(&writer);
    nb_readers--;
    if(!nb_readers)
    {
        state=IDLE;
    }
    pthread_mutex_unlock(&writer);
    //waking all the waiting threads (Although, it should be at most one writer and no reader)
    pthread_cond_broadcast(&cnd2);
    printf("reader out\n");

    
    return c;
}

int registration_insert(client_bundle_t* cl)
{   

    pthread_mutex_lock(&mtx1);
    while(state==WRITING)
        pthread_cond_wait(&cnd1,&mtx1);

    pthread_mutex_lock(&writer);
    while(state==READING)
        pthread_cond_wait(&cnd2,&writer);
    state=WRITING;
    pthread_mutex_unlock(&writer);

    if(nb_readers) printf("fucking error\n");
    //printf("writer in\n");
    if(nb_registered_clients == MAX_CLIENT){
        fprintf(stderr, "ERROR: MAX NUMBER OF CLIENTS REACHED\n");
        pthread_mutex_lock(&writer);
        state=IDLE;
        pthread_mutex_unlock(&writer);
        pthread_cond_broadcast(&cnd2);
        pthread_mutex_unlock(&mtx1);
        pthread_cond_signal(&cnd1);
        return -1;
    }
    
    /* lookup to find if key already exists */
    int i=0;

    
    for(i=0; i< nb_registered_clients; i++){
        if(registration_table[i]->key == cl->key){
            break;
        }
    }
    
    
    if(i != nb_registered_clients){
        fprintf(stderr, "Error -- id % ld already in use\n", cl->key);
        pthread_mutex_lock(&writer);
        state=IDLE;
        pthread_mutex_unlock(&writer);
        pthread_cond_broadcast(&cnd2);
        pthread_mutex_unlock(&mtx1);
        pthread_cond_signal(&cnd1);
        return -1;
    }

    /* insert cl */
    registration_table[nb_registered_clients]=cl;
    nb_registered_clients++;
    state=IDLE;
    //printf("writer out\n");
    pthread_cond_broadcast(&cnd2);
    pthread_mutex_unlock(&mtx1);
    pthread_cond_signal(&cnd1);
    
    return 0;
}


client_bundle_t* registration_remove(unsigned long key)
{

    pthread_mutex_lock(&mtx1);
    while(state==WRITING)
        pthread_cond_wait(&cnd1,&mtx1);
    //printf("writer in\n");

    pthread_mutex_lock(&writer);
    while(state==READING)
        pthread_cond_wait(&cnd2,&writer);
    state=WRITING;
    pthread_mutex_unlock(&writer);

    int i=0;
    
    for(i=0; i<nb_registered_clients; i++){
        if(registration_table[i]->key == key){
            break;
        }
    }

    if(i == nb_registered_clients){
        fprintf(stderr, "Error -- no client found\n");
        pthread_mutex_lock(&writer);
        state=IDLE;
        pthread_mutex_unlock(&writer);
        pthread_cond_broadcast(&cnd2);
        pthread_mutex_unlock(&mtx1);
        pthread_cond_signal(&cnd1);
        return NULL;
    }
    
    client_bundle_t* cl= registration_table[i];

    nb_registered_clients--;
    registration_table[i] = registration_table[nb_registered_clients];
    state=IDLE;
    //printf("writer out\n");
    pthread_cond_broadcast(&cnd2);
    pthread_mutex_unlock(&mtx1);
    pthread_cond_signal(&cnd1);
    return cl;
}
