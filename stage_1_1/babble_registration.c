#include <stdio.h>
#include <string.h>
#include <pthread.h>
#include <semaphore.h>

#include "babble_registration.h"

client_bundle_t *registration_table[MAX_CLIENT];
int nb_registered_clients;

sem_t rw_mutex,mutex;
void initialize_sem_reg()
{
    sem_init(&rw_mutex,0,1);
    sem_init(&mutex,0,1);
}
int nb_reader=0;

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
    sem_wait(&mutex);
    nb_reader++;
    if(nb_reader==1)
        sem_wait(&rw_mutex);
    sem_post(&mutex);
    //printf("r in\n");
    int i=0;
    client_bundle_t *c = NULL;

    for(i=0; i< nb_registered_clients; i++){
        if(registration_table[i]->key == key){
            c = registration_table[i];
            break;
        }
    }

    
    sem_wait(&mutex);
    nb_reader--;
    if(nb_reader==0)
        sem_post(&rw_mutex);
    sem_post(&mutex);
    //printf("r out\n");
    return c;
}

int registration_insert(client_bundle_t* cl)
{   

    sem_wait(&rw_mutex);
    //printf("w in\n");
    if(nb_registered_clients == MAX_CLIENT){
        fprintf(stderr, "ERROR: MAX NUMBER OF CLIENTS REACHED\n");
        sem_post(&rw_mutex);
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
        sem_post(&rw_mutex);
        return -1;
    }

    /* insert cl */
    registration_table[nb_registered_clients]=cl;
    nb_registered_clients++;
    sem_post(&rw_mutex);
    //printf("w out\n");
    return 0;
}


client_bundle_t* registration_remove(unsigned long key)
{

    sem_wait(&rw_mutex);
    int i=0;
    
    for(i=0; i<nb_registered_clients; i++){
        if(registration_table[i]->key == key){
            break;
        }
    }

    if(i == nb_registered_clients){
        fprintf(stderr, "Error -- no client found\n");
        sem_post(&rw_mutex);
        return NULL;
    }
    
    client_bundle_t* cl= registration_table[i];

    nb_registered_clients--;
    registration_table[i] = registration_table[nb_registered_clients];
    sem_post(&rw_mutex);
    return cl;
}
