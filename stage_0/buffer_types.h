#ifndef BUFFER_TYPES
#define BUFFER_TYPES
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#define BUFFER_INITIALIZER {NULL,NULL,0}

typedef struct r
{
    pthread_cond_t cnd;
    int val;
    int id;
    r *next;
    r *prec;
}return_t;

typedef struct T1
{
    return_t* head;
    return_t* tail;
    int nb;
}return_buff;

typedef struct CMD_buff
{
    command_t *cmd;
    CMD_buff *next;
    CMD_buff *prec;
    int id;
}cmd_buff_t;

typedef struct T2
{
    cmd_buff_t* head;
    cmd_buff_t* tail;
    int nb;
}  cmd_buff;

typedef struct ID_buff
{
    int id;
    IDs *next;
    ID_buff *prec;
}id_buff_t;

typedef struct T3
{
    id_buff_t* head;
    id_buff_t* tail;
    int nb;
}cmd_buff;

return_t *create_return(int id,int val,return_t *next,return_t *prec);
cmd_buff_t *create_buff_cell(command *cmd,cmd_buff_t *next,cmd_buff_t *prec,int id);
id_buff_t *creat_id_buff_cell(int id,id_buff_t *next,id_buff_t *prec);
#endif // !BUFFER_TYPES