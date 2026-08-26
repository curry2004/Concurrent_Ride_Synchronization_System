#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>

#define MIN_VISITORS 20
#define MAX_VISITORS 100
#define MIN_BOATS 5
#define MAX_BOATS 10
#define MIN_VISIT_TIME 30
#define MAX_VISIT_TIME 120
#define MIN_BOAT_TIME 15
#define MAX_BOAT_TIME 60

#define TIME_UNIT 100000 // 100ms is 1 minute

typedef struct
{
    int value;
    pthread_mutex_t mtx;
    pthread_cond_t cv;
} semaphore;

int n, m; // n = number of visitors, m = number of boats
int rem_n, rem_m;
int last;
semaphore visitor_sem;
pthread_t boat_thread[MAX_BOATS], visitor_thread[MAX_VISITORS];
pthread_mutex_t bmtx;
pthread_barrier_t EOS;

int BA[MAX_BOATS], BC[MAX_BOATS], BT[MAX_BOATS];
pthread_barrier_t BB[MAX_BOATS];

int P(semaphore *sem)
{
    pthread_mutex_lock(&sem -> mtx);
    sem -> value--;
    if(sem -> value < 0)
    {
        pthread_cond_wait(&sem -> cv, &sem -> mtx);
    }
    pthread_mutex_unlock(&sem -> mtx);
    return 0;
}

int V(semaphore *sem)
{
    pthread_mutex_lock(&sem -> mtx);
    sem -> value++;
    if(sem -> value <= 0)
    {
        pthread_cond_signal(&sem -> cv);
    }
    pthread_mutex_unlock(&sem -> mtx);
    return 0;
}

void *visitor(void *id)
{
    /* write code */
    int visitor_id = *(int *)id;
    int vtime = rand() % (MAX_VISIT_TIME - MIN_VISIT_TIME + 1) + MIN_VISIT_TIME;
    int rtime = rand() % (MAX_BOAT_TIME - MIN_BOAT_TIME + 1) + MIN_BOAT_TIME;

    printf("Visitor\t%3d\tStarts sightseeing for %3d minutes\n", visitor_id, vtime);
    fflush(stdout);
    usleep(vtime * TIME_UNIT);

    // wait for a boat to be available
    printf("Visitor\t%3d\tReady to ride a boat (ride time = %d)\n", visitor_id, rtime);
    fflush(stdout);
    P(&visitor_sem);

    // search to see which boat is available
    int boat_id = -1;
    pthread_mutex_lock(&bmtx);
    for(int i = 0; i < m; i++)
    {
        if(BA[i] == 1 && BC[i] == -1)
        {
            boat_id = i;
            BC[i] = visitor_id;
            BT[i] = rtime;
            break;
        }
    }
    pthread_mutex_unlock(&bmtx);

    // if boat_id is -1 then exit from whole program
    if(boat_id == -1)
    {
        printf("Visitor\t%3d\tCould not find a boat\n", visitor_id);
        exit(1);
    }

    // wait on the barrier for boat to join
    pthread_barrier_wait(&BB[boat_id]);

    printf("Visitor\t%3d\tFinds boat %d\n", visitor_id, boat_id);
    fflush(stdout);
    usleep(rtime * TIME_UNIT);

    // boat ride is over
    printf("Visitor\t%3d\tLeaving\n", visitor_id);
    fflush(stdout);
    return NULL;
}

void *boat(void *id)
{
    /* write code */
    int boat_id = *(int *)id;
    printf("Boat\t%3d\tReady\n", boat_id);
    fflush(stdout);

    while(1)
    {   
        // set availability in array
        pthread_mutex_lock(&bmtx);
        BA[boat_id] = 1;
        BC[boat_id] = -1;
        pthread_mutex_unlock(&bmtx);

        // signal the visitors that boat is ready
        V(&visitor_sem);

        // wait for someone to get on board
        pthread_barrier_wait(&BB[boat_id]);

        // checking whether all visitors are done
        pthread_mutex_lock(&bmtx);
        if(rem_n == 0)
        {
            pthread_mutex_unlock(&bmtx);
            break;
        }
        
        // reading the rtime, and marking boat as not available
        rem_n--; // this visitor is taken now
        BA[boat_id] = 0;
        int rtime = BT[boat_id];
        int visitor_id = BC[boat_id];
        pthread_mutex_unlock(&bmtx);

        // boat is ready to sail
        printf("Boat\t%3d\tStart of ride for visitor %d\n", boat_id, visitor_id);
        fflush(stdout);
        usleep(rtime * TIME_UNIT);

        // boat ride is over
        printf("Boat\t%3d\tEnd of ride for visitor %d (ride time = %d)\n", boat_id, visitor_id, rtime);
        fflush(stdout);

        // end condition
        pthread_mutex_lock(&bmtx);
        if(rem_n == 0)
        {
            if(last != -1) // only last boat will go forward
            {
                pthread_mutex_unlock(&bmtx);
                continue;
            }
            last = boat_id;
            // signal all other boats to go forward, and make them end
            for(int i = 0; i < m; i++)
            {
                if(i != boat_id)
                {
                    pthread_mutex_unlock(&bmtx);
                    pthread_barrier_wait(&BB[i]);
                    pthread_mutex_lock(&bmtx);
                }
            }
            pthread_mutex_unlock(&bmtx);
            break;
        }
        pthread_mutex_unlock(&bmtx);
    }

    pthread_mutex_lock(&bmtx);
    rem_m--;
    if(rem_m == 0) // only last boat
    {
        pthread_barrier_wait(&EOS);
    }
    pthread_mutex_unlock(&bmtx);
    return NULL;
}

int main(int argc, char **argv)
{
    // taking input the no visitors and boats
    if(argc != 3)
    {
        printf("Usage: %s <number of visitors> <number of boats>\n", argv[0]);
        exit(1);
    }
    n = atoi(argv[1]);
    m = atoi(argv[2]);
    if(n < MIN_VISITORS || n > MAX_VISITORS || m < MIN_BOATS || m > MAX_BOATS)
    {
        printf("Number of visitors must be between %d and %d\n", MIN_VISITORS, MAX_VISITORS);
        printf("Number of boats must be between %d and %d\n", MIN_BOATS, MAX_BOATS);
        exit(1);
    }
    rem_n = n;
    rem_m = m;
    
    // creating everything
    for(int i = 0; i < m; i++)
    {
        BA[i] = 0; // no boat is available now
        pthread_barrier_init(&BB[i], NULL, 2); // 1 for boat, 1 for visitor
    }
    last = -1;
    pthread_barrier_init(&EOS, NULL, 2);
    pthread_mutex_init(&bmtx, NULL);
    visitor_sem = (semaphore) {0, PTHREAD_MUTEX_INITIALIZER, PTHREAD_COND_INITIALIZER};
    int arr1[m], arr2[n];
    for(int i = 0; i < m; i++)
    {
        arr1[i] = i;
        pthread_create(&boat_thread[i], NULL, boat, (void *) &arr1[i]);
    }
    for(int i = 0; i < n; i++)
    {
        arr2[i] = i;
        pthread_create(&visitor_thread[i], NULL, visitor, (void *) &arr2[i]);
    }

    // wait for all threads to finish on barrier
    pthread_barrier_wait(&EOS);

    // destroy everything
    pthread_mutex_destroy(&bmtx);
    for(int i = 0; i < m; i++)
    {
        pthread_barrier_destroy(&BB[i]);
    }
    pthread_barrier_destroy(&EOS);
    pthread_mutex_destroy(&visitor_sem.mtx);
    pthread_cond_destroy(&visitor_sem.cv);

    return 0;
}