# Java Threads Carnival Simulator

## Purpose
The purpose of this program is to demonstrate the use of threads, semaphores, and concurrency in a system. By each thread representing a customer attending a carnvial, playing a game, and getting a prize before leaving, we show how threads act independently of one another.

## How to use
In your command line, type `javac Carnival.java` to compile. Next, type `java Carnival` to execute the program. The program can also take four integer arguments on the command line - `java Carnival <# of ms program will run for> <max # of customers to generate> <max # of customers waiting in game queue> <max # of customers in waiting area>`. For example, you could type `java Carnival 300 50 5 30`. If no arguments are entered, the program will default to `200 100 5 50` for the arguments. Observe how the threads (identified by unique numbers) all race to acquire semaphores representing things such as a waiting area, game queue, or prize queue. 