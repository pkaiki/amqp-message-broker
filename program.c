#include "program.h"

void PROGRAM_queue_declare(int fd, char queue_name[]){
  int info_file, queue_size_file;
  uint32_t intitial_value_number;
  uint32_t intitial_value_round;

  intitial_value_number = 0;
  intitial_value_round = 1;

  mkdir(queue_name, 0777);
  chdir(queue_name);

  info_file = open("info", O_WRONLY | O_CREAT, S_IRUSR | S_IWUSR);
  queue_size_file = open("queue_size", O_WRONLY | O_CREAT, S_IRUSR | S_IWUSR);

  write(info_file, &intitial_value_number, sizeof(uint32_t));
  write(info_file, &intitial_value_round, sizeof(uint32_t));
  write(queue_size_file, &intitial_value_number, sizeof(uint32_t));

  close(info_file);
  close(queue_size_file);
}

void PROGRAM_queue_consume(int fd, char queue_name[]){
  int info_file, queue_file, queue_size_file, consumer_id_list_file, consume_fifo_file, old_consumer_id_list_file;
  uint32_t number_of_consumers, roundrobin, queue_size, data_size, pid_string_size, consumer_id_size, intitial_value;
  char data[MAXLINE+1];
  char consumer_id[MAXLINE+1];
  char pid_string[MAXLINE+1];
  pid_t pid;

  chdir(queue_name);

  //Aumnta o número de consumes
  info_file = open("info", O_RDONLY);
  read(info_file, &number_of_consumers, sizeof(uint32_t));
  read(info_file, &roundrobin, sizeof(uint32_t));
  close(info_file);
  number_of_consumers++;
  info_file = open("info", O_WRONLY | O_CREAT, S_IRUSR | S_IWUSR);
  write(info_file, &number_of_consumers, sizeof(uint32_t));
  write(info_file, &roundrobin, sizeof(uint32_t));
  close(info_file);

  //Adiciona o consume na lista de ids
  pid = getpid();
  sprintf(pid_string, "%d", pid);
  pid_string_size = strlen(pid_string);
  pid_string[pid_string_size] = '\0';
  consumer_id_list_file = open("consumer_id_list", O_WRONLY | O_CREAT | O_APPEND, S_IRUSR | S_IWUSR);
  write(consumer_id_list_file, &pid_string_size, sizeof(uint32_t));
  write(consumer_id_list_file, pid_string, pid_string_size);
  close(consumer_id_list_file);

  if(number_of_consumers == 1){
    queue_size_file = open("queue_size", O_RDONLY);
    read(queue_size_file, &queue_size, sizeof(uint32_t));
    close(queue_size_file);

    intitial_value = 0;

    queue_size_file = open("queue_size", O_WRONLY | O_CREAT, S_IRUSR | S_IWUSR);
    write(queue_size_file, &intitial_value, sizeof(uint32_t));
    close(queue_size_file);

    if(queue_size != 0){
      queue_file = open("queue", O_RDONLY);
      for(int i=0; i<queue_size; i++){
        read(queue_file, &data_size, sizeof(uint32_t));
        read(queue_file, data, data_size);
        data[data_size] = '\0';
        basic_deliver(fd, queue_name, data);

        if(read_basic_ack(fd) != 0){
          PROGRAM_queue_publish(fd, queue_name, data);
        }
      }
      remove("queue");
      close(queue_file);
    }
  }

  //Round Robin
  while(1){
    mkfifo(pid_string, 0777);
    consume_fifo_file = open(pid_string, O_RDONLY);

    //read(consume_fifo_file, &data_size, sizeof(uint32_t));
    read(consume_fifo_file, &data_size, sizeof(uint32_t));
    read(consume_fifo_file, data, data_size);
    data[data_size] = '\0';
    unlink(pid_string);

    //Arruamndo o valor do Round Robin
    info_file = open("info", O_RDONLY);
    read(info_file, &number_of_consumers, sizeof(uint32_t));
    read(info_file, &roundrobin, sizeof(uint32_t));
    close(info_file);
    //Round Robin é indexado em 1
    roundrobin = (roundrobin)%number_of_consumers+1;
    info_file = open("info", O_WRONLY | O_CREAT, S_IRUSR | S_IWUSR);
    write(info_file, &number_of_consumers, sizeof(uint32_t));
    write(info_file, &roundrobin, sizeof(uint32_t));
    close(info_file);

    basic_deliver(fd, queue_name, data);
    if(read_basic_ack(fd) != 0){
      info_file = open("info", O_RDONLY);
      read(info_file, &number_of_consumers, sizeof(uint32_t));
      read(info_file, &roundrobin, sizeof(uint32_t));
      close(info_file);
      if(roundrobin == number_of_consumers){
        roundrobin = 1;
      }
      number_of_consumers--;
      if(number_of_consumers == 0){
        roundrobin = 1;
      }
      info_file = open("info", O_WRONLY | O_CREAT, S_IRUSR | S_IWUSR);
      write(info_file, &number_of_consumers, sizeof(uint32_t));
      write(info_file, &roundrobin, sizeof(uint32_t));
      close(info_file);
      
      rename("consumer_id_list", "old_consumer_id_list");
      old_consumer_id_list_file = open("old_consumer_id_list", O_RDONLY);
      consumer_id_list_file = open("consumer_id_list", O_WRONLY | O_CREAT | O_APPEND, S_IRUSR | S_IWUSR);
      for(int i=0; i<number_of_consumers+1; i++){
        read(old_consumer_id_list_file, &consumer_id_size, sizeof(uint32_t));
        read(old_consumer_id_list_file, consumer_id, consumer_id_size);
        consumer_id[consumer_id_size] = '\0';
        if(strcmp(consumer_id, pid_string) != 0){
          write(consumer_id_list_file, &consumer_id_size, sizeof(uint32_t));
          write(consumer_id_list_file, consumer_id, consumer_id_size);
        }
      }
      remove("old_consumer_id_list");
      close(old_consumer_id_list_file);
      close(consumer_id_list_file);

      PROGRAM_queue_publish(fd, queue_name, data);
      return;
    }
  }
}

void PROGRAM_queue_publish(int fd, char queue_name[], char data[]){
  int info_file, queue_file, queue_size_file, consumer_id_list_file, consume_fifo_file;
  uint32_t number_of_consumers, roundrobin, data_size, queue_size, consumer_id_size;
  char consumer_id[MAXLINE+1];

  chdir(queue_name);

  info_file = open("info", O_RDONLY);
  read(info_file, &number_of_consumers, sizeof(uint32_t));
  read(info_file, &roundrobin, sizeof(uint32_t));

  // Caso nao tenha nenhum consumer, coloca na fila
  if(number_of_consumers == 0){
    queue_size_file = open("queue_size", O_RDONLY);
    read(queue_size_file, &queue_size, sizeof(uint32_t));
    close(queue_size_file);

    queue_size++;

    queue_size_file = open("queue_size", O_WRONLY | O_CREAT, S_IRUSR | S_IWUSR);
    write(queue_size_file, &queue_size, sizeof(uint32_t));
    close(queue_size_file);

    data_size = strlen(data);
    queue_file = open("queue", O_WRONLY | O_CREAT | O_APPEND, S_IRUSR | S_IWUSR);
    write(queue_file, &data_size, sizeof(uint32_t));
    write(queue_file, data, strlen(data));
    close(queue_file);
  }

  // Caso haja um consumer, escreve nele de acordo com o roundrobin
  else{
    consumer_id_list_file = open("consumer_id_list", O_RDONLY);

    for(int i=0; i<roundrobin; i++){
      read(consumer_id_list_file, &consumer_id_size, sizeof(uint32_t));
      read(consumer_id_list_file, consumer_id, consumer_id_size);
    }

    consumer_id[consumer_id_size] = '\0';

    close(consumer_id_list_file);

    consume_fifo_file = open(consumer_id, O_WRONLY);
    data_size = strlen(data);

    if(write(consume_fifo_file, &data_size, sizeof(uint32_t)) < 0){
      printf("A error occurred\n");
    }
    if(write(consume_fifo_file, data, data_size) == -1){
      perror("write failed");
    }
    close(consume_fifo_file);
  }

  close(info_file);
}
