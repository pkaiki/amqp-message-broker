#include "operations.h"

/*
int read_exact(int fd, void* buf, size_t to_read){
        size_t read_so_far = 0;
        while(1){
                size_t cur_read = read(fd, buf, to_read-read_so_far);
                if(cur_read == -1) return -1;
                if(cur_read == 0) return -1;

                read_so_far += cur_read;
                if(read_so_far == cur_read) return 0;
        }
}

int write_exact(int fd, void* buf, size_t to_write){
        size_t write_so_far = 0;
        while(1){
                size_t cur_write = write(fd, buf, to_write-write_so_far);
                if(cur_write == -1) return -1;
                if(cur_write == 0) return -1;

                write_so_far += cur_write;
                if(write_so_far == cur_write) return 0;
        }
}
*/
