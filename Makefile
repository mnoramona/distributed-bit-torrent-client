build:
	mpicc -o main main.c -pthread -Wall

clean:
	rm -rf main
