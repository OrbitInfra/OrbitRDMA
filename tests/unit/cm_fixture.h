/* Numeric active external-QP CM fixture. It owns only its id, event and context. */
#include <rdma/rdma_cma.h>
int rdma_getaddrinfo(const char *node, const char *service, const struct rdma_addrinfo *hints,
                     struct rdma_addrinfo **out) {
    (void)node; (void)service; (void)hints;
    *out = calloc(1, sizeof(**out));
    return *out ? 0 : ENOMEM;
}
void rdma_freeaddrinfo(struct rdma_addrinfo *info) { free(info); }
int rdma_create_ep(struct rdma_cm_id **out, struct rdma_addrinfo *info, struct ibv_pd *pd,
                   struct ibv_qp_init_attr *attr) {
    (void)info;
    if (pd || attr) return EINVAL;
    struct rdma_cm_id *id = calloc(1, sizeof(*id));
    if (!id) return ENOMEM;
    id->verbs = ibv_open_device(&devices[is("cm_other_device") ? 1 : 0]);
    id->event = calloc(1,sizeof(*id->event));
    id->port_num = 1;
    *out = id;
    event("cm_id");
    return 0;
}
void rdma_destroy_ep(struct rdma_cm_id *id) {
    event("cm_destroy");
    ibv_close_device(id->verbs);
    free(id->event);
    free(id);
}
int rdma_listen(struct rdma_cm_id *id, int backlog) { (void)id; (void)backlog; return EOPNOTSUPP; }
int rdma_get_request(struct rdma_cm_id *id, struct rdma_cm_id **out) { (void)id;(void)out;return EOPNOTSUPP; }
int rdma_accept(struct rdma_cm_id *id, struct rdma_conn_param *p) { (void)id;(void)p;return EOPNOTSUPP; }
int rdma_create_qp(struct rdma_cm_id *id, struct ibv_pd *pd, struct ibv_qp_init_attr *a) {
    (void)id; (void)pd; (void)a; return EOPNOTSUPP;
}
__be16 rdma_get_src_port(struct rdma_cm_id *id) { (void)id; return 0; }
int rdma_connect(struct rdma_cm_id *id, struct rdma_conn_param *p) {
    if (id->qp || !p || !find_qp(p->qp_num)) return EINVAL;
    if (event("cm_connect")) return ECONNREFUSED;
    id->event->event = RDMA_CM_EVENT_CONNECT_RESPONSE;
    id->event->param.conn.initiator_depth = 1;
    id->event->param.conn.responder_resources = 2;
    return 0;
}
int rdma_establish(struct rdma_cm_id *id) { (void)id;return event("cm_establish") ? EIO : 0; }
int rdma_init_qp_attr(struct rdma_cm_id *id,struct ibv_qp_attr *a,int *mask) {
    switch (a->qp_state) {
    case IBV_QPS_INIT:
        a->port_num = id->port_num;
        *mask = IBV_QP_STATE|IBV_QP_PKEY_INDEX|IBV_QP_PORT|IBV_QP_ACCESS_FLAGS;
        break;
    case IBV_QPS_RTR:
        a->dest_qp_num=0x4321;
        a->rq_psn=0x345; a->path_mtu=IBV_MTU_1024;
        a->ah_attr.port_num=1; a->ah_attr.is_global=1; a->ah_attr.grh.hop_limit=64;
        a->ah_attr.grh.sgid_index=is("cm_other_gid")?0:1;
        a->ah_attr.grh.dgid.raw[15]=7;
        *mask=IBV_QP_STATE|IBV_QP_AV|IBV_QP_PATH_MTU|IBV_QP_DEST_QPN|IBV_QP_RQ_PSN|IBV_QP_MAX_DEST_RD_ATOMIC|IBV_QP_MIN_RNR_TIMER;
        break;
    case IBV_QPS_RTS:
        a->sq_psn=0x567;
        *mask=IBV_QP_STATE|IBV_QP_TIMEOUT|IBV_QP_RETRY_CNT|IBV_QP_RNR_RETRY|IBV_QP_SQ_PSN|IBV_QP_MAX_QP_RD_ATOMIC;
        break;
    default: return EINVAL;
    }
    return 0;
}
