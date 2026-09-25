#include "protocol_header.h"

int protocol_header(int fd){
	int i;
	char literal_amqp[4];
	uint8_t protocol_version_expected[] = {(uint8_t) 0,(uint8_t) 9,(uint8_t) 1};
	uint8_t protocol_id[1];
	uint8_t protocol_version[3];

	/* Literal AMQP */
	read_exact(fd, literal_amqp, 4);
	for(i=0; i<4; i++){
		if(literal_amqp[i] != "AMQP"[i]) return -1;
	}

	/* Protocol-id */
	read_exact(fd, protocol_id, 1);
	if(protocol_id[0] != 0) return -1;

	/* Protocol-version */
	read_exact(fd, protocol_version, 3);
	for(i=0; i<3; i++){
		if(protocol_version[i] != protocol_version_expected[i]) return -1;
	}
	return 0;
}
