#include <stdlib.h>
#include "buffer_types.h"

return_t *create_return(int id,int val,return_t *next,return_t *prec)
{
    return_t *res=(return_t *)malloc(sizeof(return_t ));
    res->val=val;
    res->cnd=PTHREAD_COND_INITIALIZER;
    res->id=id;
    res->next=next;
    res->prec=prec;
    return res;
}
cmd_buff_t *create_buff_cell(command *cmd,cmd_buff_t *next,cmd_buff_t *prec,int id)
{
    cmd_buff_t *res=(cmd_buff_t *)malloc(sizeof(cmd_buff_t));
    res->next=next;
    res->prec=prec;
    res->id=id;
    return res;

}
id_buff_t *creat_id_buff_cell(int id,id_buff_t *next,id_buff_t *prec)
{
    id_buff_t *res=(id_buff_t *)malloc(sizeof(id_buff_t ));
    res->id=id;
    res->next;
    res->prec=prec;
    return res;
}

void add_to_buff_r(return_buffer *buff,int id,int val)
{
    return_buffer_t *ret = buff->head;
    while(ret)
    {
        if(ret->id==id)
            break;
        ret=ret->next;
    }
    if(ret)
        
        ret->val=val;
    else
        buff->tail->next=create_return(id,val,NULL,buff->tail);
    
}


