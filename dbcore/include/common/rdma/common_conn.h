//
// Created by 胡中波 on 2024/5/13.
//

#ifndef NVM_RDMA_CLIENT_COMMON_CONN_H
#define NVM_RDMA_CLIENT_COMMON_CONN_H

#include <cstring>
#include <librpma.h>

/*
 * Limited by the maximum length of the private data
 * for rdma_connect() in case of RDMA_PS_TCP (56 bytes).
 */
#define DESCRIPTORS_MAX_SIZE 24

struct common_data {
    uint64_t data_offset;	/* user data offset */  //mod   16->64
    uint8_t mr_desc_size;	/* size of mr_desc in descriptors[] */
    uint8_t pcfg_desc_size;	/* size of pcfg_desc in descriptors[] */
    uint64_t data_length;   //add   
    /* buffer containing mr_desc and pcfg_desc */
    char descriptors[DESCRIPTORS_MAX_SIZE];
};

#define KILOBYTE 1024

#define TIMEOUT_15S (15000) /* [msec] == 15s */

void *malloc_aligned(size_t size);

int common_peer_via_address(const char *addr,
                            enum rpma_util_ibv_context_type type,
                            struct rpma_peer **peer_ptr);

#define client_peer_via_address(addr, peer_ptr) \
		common_peer_via_address(addr, RPMA_UTIL_IBV_CONTEXT_REMOTE, \
				peer_ptr)

#define server_peer_via_address(addr, peer_ptr) \
		common_peer_via_address(addr, RPMA_UTIL_IBV_CONTEXT_LOCAL, \
				peer_ptr)

int client_connect(struct rpma_peer *peer, const char *addr, const char *port,
                   struct rpma_conn_cfg *cfg, struct rpma_conn_private_data *pdata,
                   struct rpma_conn **conn_ptr);

int server_accept_connection(struct rpma_ep *ep, struct rpma_conn_cfg *cfg,
                             struct rpma_conn_private_data *pdata,
                             struct rpma_conn **conn_ptr);

int common_wait_for_conn_close_and_disconnect(struct rpma_conn **conn_ptr);
int common_disconnect_and_wait_for_conn_close(struct rpma_conn **conn_ptr);

int wait_and_validate_completion(struct rpma_conn *conn, enum ibv_wc_opcode expected_opcode,
                                 struct ibv_wc *wc);


#endif //NVM_RDMA_CLIENT_COMMON_CONN_H
