#include <mpi.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <stdbool.h>

// System management constants
#define TRACKER_RANK 0
#define MAX_FILES 10
#define MAX_FILENAME 15
#define HASH_SIZE 32
#define MAX_CHUNKS 100

#define MAX_OWNER 100
#define MAX_MESSAGE_SIZE 20

// MPI tags for different types of messages
enum MPI_TAGS { INFO_FILE_TAG, REQUEST_TRACKER_TAG, RESPONSE_TRACKER_TAG, SEND_UPLOAD, CHUNK_DATA_TAG };

// Messages sent via MPI
const char *MESSAGES[] = { "OWNERS REQUEST", "READY", "DONE", "FILES OK", "CHUNK REQUEST" };
enum MessageIndex { OWNERS_REQUEST, READY, DONE, FILES_OK, CHUNK_REQUEST };

// Structure for file chunk details
typedef struct {
    char hash[HASH_SIZE];
    int owners[MAX_OWNER];
    int count_owners;
    int index;
} chunk_details;

// Structure for file information
typedef struct {
    char filename[MAX_FILENAME];
    chunk_details chunks[MAX_CHUNKS];
    int chunks_count;
} file_info;

// Global variables to store files and their metadata (Tracker side)
file_info files[MAX_FILES];
int files_count = 0;

// Structure for files requested by peers
typedef struct {
    char filename[MAX_FILENAME];
    int chunks_recv[MAX_CHUNKS];
    int chunks_count_recv;
    chunk_details chunks[MAX_CHUNKS];
} file_requested;

// Global variables for managing requested files
file_requested requested_files[MAX_FILES];
int requested_files_count = 0;
int requested_files_completed = 0;

// Variables for files owned by a peer
file_info files_owned[MAX_FILES];
int files_owned_count = 0;

int numtasks; // Total number of MPI tasks

// Function to create a client file based on received chunks
void create_client_file(int rank, char *filename, char *hash, int chunk_index) {
    char clientfilename[MAX_FILENAME];
    sprintf(clientfilename, "client%d_%s", rank, filename);

    // Open file in write mode for the first chunk, or append mode for subsequent chunks
    const char *mode = (chunk_index == 0) ? "w" : "a";
    FILE *output = fopen(clientfilename, mode);
    if (output == NULL) {
        fprintf(stderr, "Failed to open file %s\n", clientfilename);
        return;
    }
    fwrite(hash, sizeof(char), HASH_SIZE, output);
    fprintf(output, "\n");
    fclose(output);
}

// Function to send a request to the tracker
void send_request_to_tracker(int messageIndex, const char* filename) {
    MPI_Send(MESSAGES[messageIndex], strlen(MESSAGES[messageIndex]) + 1, MPI_CHAR, TRACKER_RANK, REQUEST_TRACKER_TAG, MPI_COMM_WORLD); // Trimite cererea
    MPI_Send(filename, strlen(filename) + 1, MPI_CHAR, TRACKER_RANK, REQUEST_TRACKER_TAG, MPI_COMM_WORLD); // Trimite numele fișierului
}

// Function to receive the number of chunks from the tracker
int receive_chunk_count(const char* filename) {
    int chunks_count;
    MPI_Status status;

    if (MPI_Recv(&chunks_count, 1, MPI_INT, TRACKER_RANK, RESPONSE_TRACKER_TAG, MPI_COMM_WORLD, &status) != MPI_SUCCESS) {
        fprintf(stderr, "Failed to receive chunk count for file %s from tracker\n", filename);
        return -1;
    }
    return chunks_count;
}

// Function to receive details for a specific chunk
int receive_chunk_details(chunk_details *chunk, int index, const char* filename) {
    MPI_Status status;

    if (MPI_Recv(&chunk->count_owners, 1, MPI_INT, TRACKER_RANK, RESPONSE_TRACKER_TAG, MPI_COMM_WORLD, &status) != MPI_SUCCESS ||
        MPI_Recv(&chunk->index, 1, MPI_INT, TRACKER_RANK, RESPONSE_TRACKER_TAG, MPI_COMM_WORLD, &status) != MPI_SUCCESS ||
        MPI_Recv(chunk->owners, chunk->count_owners, MPI_INT, TRACKER_RANK, RESPONSE_TRACKER_TAG, MPI_COMM_WORLD, &status) != MPI_SUCCESS) {
        fprintf(stderr, "Failed to receive chunk %d data for file %s from tracker\n", index, filename);
        return -1;
    }
    return 0;
}

// Main function to request file information from the tracker
void request_file_info_from_tracker(int rank, char *filename, chunk_details *chunks, int *chunks_count) {
    send_request_to_tracker(OWNERS_REQUEST, filename);
    *chunks_count = receive_chunk_count(filename);
    if (*chunks_count == -1) return; // Error handling if chunk count receipt failed

    for (int i = 0; i < *chunks_count; i++) {
        if (receive_chunk_details(&chunks[i], i, filename) == -1) {
            return; // Exit if chunk detail receipt failed
        }
    }
}

// Function to request a specific chunk from another peer
void request_chunk_from_peer(int rank, char *filename, int file_index, chunk_details *chunks, char *hash, int chunk_index) {
    int chosen_owner = chunks[chunk_index].owners[0]; // Select the first available owner

    MPI_Send(MESSAGES[CHUNK_REQUEST], strlen(MESSAGES[CHUNK_REQUEST]) + 1, MPI_CHAR, chosen_owner, SEND_UPLOAD, MPI_COMM_WORLD);
    MPI_Send(requested_files[file_index].filename, MAX_FILENAME, MPI_CHAR, chosen_owner, SEND_UPLOAD, MPI_COMM_WORLD);
    MPI_Send(&chunks[chunk_index].index, 1, MPI_INT, chosen_owner, SEND_UPLOAD, MPI_COMM_WORLD);
    MPI_Recv(hash, HASH_SIZE + 1, MPI_CHAR, chosen_owner, CHUNK_DATA_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    requested_files[file_index].chunks_recv[chunk_index] = chosen_owner;
    requested_files[file_index].chunks_count_recv++;
    strcpy(requested_files[file_index].chunks[chunk_index].hash, hash);
    requested_files[file_index].chunks[chunk_index].index = chunk_index;
}

// Function to manage the download process of a requested file
void manage_file_requested(int rank, char *filename, int file_index) {
    chunk_details chunks[MAX_CHUNKS];
    int chunks_count = 0;
    request_file_info_from_tracker(rank, filename, chunks, &chunks_count);

    for (int i = 0; i < chunks_count; i++) {
        char hash[HASH_SIZE + 1];
        request_chunk_from_peer(rank, filename, file_index, chunks, hash, i);
    }

    if (requested_files[file_index].chunks_count_recv == chunks_count) {
        for (int i = 0; i < requested_files[file_index].chunks_count_recv; i++) {
            create_client_file(rank, filename, requested_files[file_index].chunks[i].hash, i);
        }
        requested_files_completed++;
    }
}

// Thread function for downloading files
void *download_thread_func(void *arg) {
    int rank = *(int*) arg;
    bool allFilesCompleted = false;

    while (!allFilesCompleted) {
        allFilesCompleted = true;
        for (int i = 0; i < requested_files_count; i++) {
            manage_file_requested(rank, requested_files[i].filename, i);
            // Check if there are still chunks left to download
            if (requested_files[i].chunks_count_recv < files[i].chunks_count) {
                allFilesCompleted = false;
            }
        }
        if (!allFilesCompleted) {
            usleep(1000);  // Short sleep to reduce CPU load
        }
    }
    // Notify tracker that this peer has finished all downloads
    MPI_Send(MESSAGES[READY], strlen(MESSAGES[READY]) + 1, MPI_CHAR, TRACKER_RANK, REQUEST_TRACKER_TAG, MPI_COMM_WORLD);
    return NULL;
}

// Thread function for uploading files/chunks to other peers
void *upload_thread_func(void *arg) {
    int rank = *(int *)arg;
    MPI_Status status;
    char request[MAX_MESSAGE_SIZE];

    while (true) {
        MPI_Recv(request, sizeof(request), MPI_CHAR, MPI_ANY_SOURCE, SEND_UPLOAD, MPI_COMM_WORLD, &status);
        if (strcmp(request, MESSAGES[CHUNK_REQUEST]) == 0) {
            char filename[MAX_FILENAME];
            int chunk_index;

            // Receive request details (filename and chunk index)
            MPI_Recv(filename, sizeof(filename), MPI_CHAR, status.MPI_SOURCE, SEND_UPLOAD, MPI_COMM_WORLD, &status);
            MPI_Recv(&chunk_index, 1, MPI_INT, status.MPI_SOURCE, SEND_UPLOAD, MPI_COMM_WORLD, &status);

            // Search for the requested file in the local database
            for (int i = 0; i < files_owned_count; i++) {
                if (strcmp(files_owned[i].filename, filename) == 0) {
                    MPI_Send(files_owned[i].chunks[chunk_index].hash, HASH_SIZE + 1, MPI_CHAR, status.MPI_SOURCE, CHUNK_DATA_TAG, MPI_COMM_WORLD);
                    break;
                }
            }
        } else if (strcmp(request, MESSAGES[DONE]) == 0) {
            // Termination signal received from tracker
            break;
        }
    }
    return NULL;
}

// Function to receive file details from a node (Tracker side)
void receive_file_details(int node_rank, int *current_file_index) {
    char filename[MAX_FILENAME];
    int num_chunks;
    char hash[HASH_SIZE];

    // Receive basic file info
    MPI_Recv(filename, MAX_FILENAME, MPI_CHAR, node_rank, INFO_FILE_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    MPI_Recv(&num_chunks, 1, MPI_INT, node_rank, INFO_FILE_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    *current_file_index = files_count++;
    strcpy(files[*current_file_index].filename, filename);
    files[*current_file_index].chunks_count = num_chunks;

    // Receive details for each individual chunk
    for (int k = 0; k < num_chunks; k++) {
        MPI_Recv(hash, HASH_SIZE, MPI_CHAR, node_rank, INFO_FILE_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        strcpy(files[*current_file_index].chunks[k].hash, hash);
        files[*current_file_index].chunks[k].count_owners = 1;
        files[*current_file_index].chunks[k].owners[0] = node_rank;
        files[*current_file_index].chunks[k].index = k;
    }
}

// Function to send confirmation to all peer nodes
void send_confirmation_to_nodes(int numtasks) {
    for (int i = 1; i < numtasks; i++) {
        MPI_Send(MESSAGES[FILES_OK], strlen(MESSAGES[FILES_OK]) + 1, MPI_CHAR, i, INFO_FILE_TAG, MPI_COMM_WORLD);
    }
}

// Function to add files to the tracker's database during initialization
void add_files_to_tracker_database(int numtasks, int rank) {
    int files_owned;
    for (int i = 1; i < numtasks; i++) {
        MPI_Recv(&files_owned, 1, MPI_INT, i, INFO_FILE_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        for (int j = 0; j < files_owned; j++) {
            int current_file_index;
            receive_file_details(i, &current_file_index);
        }
    }
    send_confirmation_to_nodes(numtasks);
}

// Function to notify all peers that the entire process is complete
void notify_peers_process_complete(int numtasks) {
    for (int i = 1; i < numtasks; i++) {
        MPI_Send(MESSAGES[DONE], strlen(MESSAGES[DONE]) + 1, MPI_CHAR, i, SEND_UPLOAD, MPI_COMM_WORLD);
    }
}

// Function to handle incoming requests at the tracker
void handle_requests(int numtasks, int rank, int *clients_ready) {
    char request[MAX_MESSAGE_SIZE];
    MPI_Status status;

    MPI_Recv(request, 15, MPI_CHAR, MPI_ANY_SOURCE, REQUEST_TRACKER_TAG, MPI_COMM_WORLD, &status);
    if (strcmp(request, MESSAGES[OWNERS_REQUEST]) == 0) {
        char filename_req[MAX_FILENAME];
        MPI_Recv(filename_req, MAX_FILENAME, MPI_CHAR, status.MPI_SOURCE, REQUEST_TRACKER_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        for(int i = 0; i < files_count; i++) {
            if (strcmp(files[i].filename, filename_req) == 0) {
                // Send file metadata and chunk ownership information
                MPI_Send(&files[i].chunks_count, 1, MPI_INT, status.MPI_SOURCE, RESPONSE_TRACKER_TAG, MPI_COMM_WORLD);
                for(int j = 0; j < files[i].chunks_count; j++) {
                    MPI_Send(&files[i].chunks[j].count_owners, 1, MPI_INT, status.MPI_SOURCE, RESPONSE_TRACKER_TAG, MPI_COMM_WORLD);
                    MPI_Send(&files[i].chunks[j].index, 1, MPI_INT, status.MPI_SOURCE, RESPONSE_TRACKER_TAG, MPI_COMM_WORLD);
                    MPI_Send(files[i].chunks[j].owners, files[i].chunks[j].count_owners, MPI_INT, status.MPI_SOURCE, RESPONSE_TRACKER_TAG, MPI_COMM_WORLD);
                }
                break;
            }
        }
    } else if (strcmp(request, MESSAGES[READY]) == 0) {
        // Mark peer as finished with downloads
        clients_ready[status.MPI_SOURCE] = 1;
    }
}

// Check if all peer nodes have completed their tasks
bool check_if_all_ready(int numtasks, int *clients_ready) {
    for(int i = 1; i < numtasks; i++) {
        if(clients_ready[i] == 0) {
            return false;
        }
    }
    return true;
}

// Main logic for the tracker process
void tracker(int numtasks, int rank) {
    add_files_to_tracker_database(numtasks, rank);
    int clients_ready[numtasks];
    memset(clients_ready, 0, sizeof(clients_ready)); // Initialize ready array to 0

    while(1) {
        handle_requests(numtasks, rank, clients_ready);
        if(check_if_all_ready(numtasks, clients_ready)) {
            notify_peers_process_complete(numtasks);
            break;
        }
    }
}

// Read initial state/input for a peer from its specific file
bool read_input_data(const char* infilename, int rank) {
    FILE *input = fopen(infilename, "r");
    if (input == NULL) {
        return false;
    }

    int chunks;
    char filename[MAX_FILENAME], hash[HASH_SIZE];

    // Read files owned by the peer
    fscanf(input, "%d", &files_owned_count);
    for(int i = 0; i < files_owned_count; i++) {
        fscanf(input, "%s", filename);
        strcpy(files_owned[i].filename, filename);
        fscanf(input, "%d", &chunks);
        files_owned[i].chunks_count = chunks;

        for(int j = 0; j < chunks; j++) {
            fscanf(input, "%s", hash);
            hash[HASH_SIZE] = '\0';
            strcpy(files_owned[i].chunks[j].hash, hash);
        }
    }

    // Read files requested by the peer
    fscanf(input, "%d", &requested_files_count);
    for(int i = 0; i < requested_files_count; i++) {
        fscanf(input, "%s", filename);
        strcpy(requested_files[i].filename, filename);

        for(int j = 0; j < MAX_CHUNKS; j++) {
            requested_files[i].chunks_recv[j] = -1;
        }
    }
    fclose(input);
    return true;
}

// Initial communication between peer and tracker to register files
bool communicate_with_tracker(int rank) {
    // Send number of files and each file's details to tracker
    MPI_Send(&files_owned_count, 1, MPI_INT, TRACKER_RANK, INFO_FILE_TAG, MPI_COMM_WORLD);
    for (int i = 0; i < files_owned_count; i++) {
        MPI_Send(files_owned[i].filename, MAX_FILENAME, MPI_CHAR, TRACKER_RANK, INFO_FILE_TAG, MPI_COMM_WORLD);
        MPI_Send(&files_owned[i].chunks_count, 1, MPI_INT, TRACKER_RANK, INFO_FILE_TAG, MPI_COMM_WORLD);
        for (int j = 0; j < files_owned[i].chunks_count; j++) {
            MPI_Send(files_owned[i].chunks[j].hash, HASH_SIZE, MPI_CHAR, TRACKER_RANK, INFO_FILE_TAG, MPI_COMM_WORLD);
        }
    }

    char response[MAX_MESSAGE_SIZE];
    MPI_Recv(response, sizeof(response), MPI_CHAR, TRACKER_RANK, INFO_FILE_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    if (strcmp(response, MESSAGES[FILES_OK]) != 0) {
        return false;
    }

    return true;
}

// Main logic for the peer processes
void peer(int numtasks, int rank) {
    char infilename[MAX_FILENAME] = "in";
    char rank_str[5];
    snprintf(rank_str, sizeof(rank_str), "%d", rank);
    strcat(infilename, rank_str);
    strcat(infilename, ".txt");

    if (!read_input_data(infilename, rank) || !communicate_with_tracker(rank)) {
        exit(-1);
    }

    pthread_t download_thread, upload_thread;
    void *status;

    int r;
    // Create download thread
    r = pthread_create(&download_thread, NULL, download_thread_func, (void *) &rank);
    if (r) {
        printf("Error creating download thread\n");
        exit(-1);
    }

    // Create upload thread
    r = pthread_create(&upload_thread, NULL, upload_thread_func, (void *) &rank);
    if (r) {
        printf("Error creating upload thread\n");
        exit(-1);
    }

    // Wait for threads to finish
    r = pthread_join(download_thread, &status);
    if (r) {
        printf("Error waiting for download thread\n");
        exit(-1);
    }

    r = pthread_join(upload_thread, &status);
    if (r) {
        printf("Error waiting for upload thread\n");
        exit(-1);
    }
}

int main (int argc, char *argv[]) {
    int numtasks, rank;
 
    int provided;
    // Initialize MPI with multi-threading support
    MPI_Init_thread(&argc, &argv, MPI_THREAD_MULTIPLE, &provided);
    if (provided < MPI_THREAD_MULTIPLE) {
        fprintf(stderr, "MPI does not support multi-threading\n");
        exit(-1);
    }
    MPI_Comm_size(MPI_COMM_WORLD, &numtasks);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);

    if (rank == TRACKER_RANK) {
        tracker(numtasks, rank);
    } else {
        peer(numtasks, rank);
    }
    MPI_Finalize();
}