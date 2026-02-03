// Carnival.java
// CSCE 36103 - Carnival simulator
// Name: Braeden Barlow
// Compile: javac Carnival.java
// Run:     java Carnival <simulation time> <number of customers> <max customers at each game> <max customers in waiting area>
// Example: java Carnival 200 100 5 50
//


import java.util.*;
import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.ReentrantLock;

public class Carnival {

    // ---- Simulation constants ----
    static final int MS_PER_SIM_SECOND = 1;
    enum Game {FISH, RING, KNOCK}

    private static void log(String message)
    {
        System.out.println(message);
    }
    

    // ---- Customer record ----
    static class Customer {
        // Variables
        int id;
        Game game;
        long genWallMs;
        long enqWallMs;

        // Constructor
        Customer(int id, Game game, long genWallMs) {
            this.id = id; this.game = game; this.genWallMs = genWallMs;
            this.enqWallMs = System.currentTimeMillis();
        }

        //Multiple methods to do some things
    }

    // ---- Per-game FIFO queue protected by ReentrantLock ----
    static class GameQueue {
        private final ReentrantLock lock = new ReentrantLock(true);
        private final ArrayDeque<Customer> q = new ArrayDeque<>();
        private int queueLength = 0;

        // Code to add Customers to queue, protecting with lock

        boolean enqueue (Customer c)
        {
            lock.lock();
            try
            {
                q.addLast(c);
                queueLength++;
                return true;
            }
            finally
            {
                lock.unlock();
            }
        }

        boolean isEmpty()
        {
            lock.lock();
            try
            {
                return q.isEmpty();
            }
            finally
            {
                lock.unlock();
            }
        }

        Customer peekFirst()
        {
            lock.lock();
            try
            {
                return q.peekFirst();
            }
            finally
            {
                lock.unlock();
            }
        }

        void dequeue()
        {
            lock.lock();
            try
            {
                q.removeFirst();
                queueLength--;
            }
            finally
            {
                lock.unlock();
            }
        }

        int getQueueLength()
        {
            return queueLength;
        }
    }

    // ---- Shared structures ----
    static final GameQueue fishQ = new GameQueue();
    static final GameQueue ringQ = new GameQueue();
    static final GameQueue knockQ = new GameQueue();
    static final GameQueue prizeQueue = new GameQueue();

    // Counting semaphores for queue capacities (assignment: fishQ / ringQ / knockQ)
    static Semaphore fishQueueSem;
    static Semaphore ringQueueSem;
    static Semaphore knockQueueSem;
    static Semaphore prizeQueueSem;

    // Other semaphores
    static Semaphore waitingAreaSem;
    static Semaphore prizeTellerSem;

    // Game mutex semaphores (capacity 1)
    static final Semaphore fishGameSem = new Semaphore(1, true);
    static final Semaphore ringGameSem = new Semaphore(1, true);
    static final Semaphore knockGameSem = new Semaphore(1, true);

    // Controller/Customer rendezvous: when a customer finishes, it signals controller
    static final Semaphore finishedFish = new Semaphore(0);
    static final Semaphore finishedRing = new Semaphore(0);
    static final Semaphore finishedKnock = new Semaphore(0);

    // Stats guarded by a simple lock (avoid 'synchronized')
    static final ReentrantLock statsLock = new ReentrantLock(true);
    static int spawnedCustomers = 0, prizeCustomers = 0;
    static int finishedCount = 0, turnedAwayCount = 0;

    // Stop flags
    static volatile boolean generationDone = false;

    // ---- Worker: one thread per customer ----
    static class CustomerWorker extends Thread {
        final Customer c;

        CustomerWorker(Customer c) { this.c = c; }

        @Override public void run() {
            try {
                // Try to acquire a slot in the appropriate game queue; if full, wait.
                Semaphore finishedSem;
                Semaphore gameSem;
                Semaphore queueSem;
                GameQueue queue;
                if (c.game == Game.FISH)
                {
                    finishedSem = finishedFish;
                    gameSem = fishGameSem;
                    queueSem = fishQueueSem;
                    queue = fishQ;
                }
                else if (c.game == Game.RING)
                {
                    finishedSem = finishedRing;
                    gameSem = ringGameSem;
                    queueSem = ringQueueSem;
                    queue = ringQ;
                }
                else
                {
                    finishedSem = finishedKnock;
                    gameSem = knockGameSem;
                    queueSem = knockQueueSem;
                    queue = knockQ;
                }

                log(String.format("Customer %d arrives at the carnival.", c.id));

                if (!waitingAreaSem.tryAcquire())
                {
                    printLeave();
                    return;
                }

                log(String.format("Customer %d enters the waiting area.", c.id));

                while (!queueSem.tryAcquire())
                {
                    Thread.sleep(1);
                }

                waitingAreaSem.release();

                queue.enqueue(c);
                log(String.format("Customer %d approaches %s game. Waiting: %d", c.id, c.game, queue.getQueueLength()));

                // Mark wait start (after enqueued)
                c.enqWallMs = System.currentTimeMillis();

                // The controller will pick the head of a queue and let exactly one proceed:
                // We cooperate by spinning lightly until we're the head and the game is free.
                // (No 'synchronized'; minimal busy-wait with a short sleep.)
                while (true)
                {
                    if (gameSem.tryAcquire())
                    {
                        if (queue.peekFirst() == c)
                        {
                            break;
                        }
                        gameSem.release();
                    }
                    try
                    {
                        Thread.sleep(1);
                    }
                    catch (InterruptedException ignored)
                    {}
                }

                // We are head and hold the game; dequeue ourselves
                queue.dequeue();
                queueSem.release();

                // End of waiting
                long waitMs = System.currentTimeMillis() - c.enqWallMs;

                // Play game
                int rand = new Random().nextInt(20) + 1;
                int gameTimeMs = rand;

                try
                {
                    Thread.sleep(gameTimeMs);
                }
                catch (InterruptedException ignored)
                {}

                // Free queue slot and game
                gameSem.release();

                log(String.format("Customer %d leaves %s game.", c.id, c.game));

                while (!prizeQueueSem.tryAcquire())
                {
                    Thread.sleep(1);
                }

                prizeQueue.enqueue(c);

                while (true)
                {
                    if (prizeTellerSem.tryAcquire())
                    {
                        if (prizeQueue.peekFirst() == c)
                        {
                            break;
                        }
                        prizeTellerSem.release();
                    }
                    try
                    {
                        Thread.sleep(1);
                    }
                    catch (InterruptedException ignored)
                    {}
                }

                prizeCustomers++;
                prizeQueue.dequeue();
                prizeQueueSem.release();

                log(String.format("Customer %d enters prize teller area. (Count: %d)", c.id, prizeCustomers));

                int prizeTime = new Random().nextInt(20) + 1;

                try
                {
                    Thread.sleep(prizeTime);
                }
                catch (InterruptedException ignored)
                {}

                prizeCustomers--;
                prizeTellerSem.release();

                log(String.format("Customer %d leaves the carnival.", c.id));

                // Stats. Notice unlock in the finally{} block
                statsLock.lock();
                try { finishedCount++; } finally { statsLock.unlock(); }

                // Tell controller one finished
                finishedSem.release();

            } catch (Exception e) {
                // On any unexpected error, free any held slot to avoid deadlock
                try {
                    if (c.game == Game.FISH) 
                    {
                        finishedFish.release();
                        fishGameSem.release();
                        fishQueueSem.release();
                    }
                    else if (c.game == Game.RING)
                    {
                        finishedRing.release();
                        ringGameSem.release();
                        ringQueueSem.release();
                    }
                    else
                    {
                        finishedKnock.release();
                        knockGameSem.release();
                        knockQueueSem.release();
                    }
                    waitingAreaSem.release();
                    prizeQueueSem.release();
                    prizeTellerSem.release();
                } catch (Exception ignored) {}
            }
        }

        // Print leaving and update turnedAwayCount
        private void printLeave()
        {
            log(String.format("Customer %d leaves the carnival. (Waiting Area Full)", c.id));
            statsLock.lock();
            try
            {
                turnedAwayCount++;
            }
            finally
            {
                statsLock.unlock();
            }
        }
    }

    // ---- Controller: chooses which game goes next (alternates when possible) ---- (Except it doesn't cause it does nothing)
    static class Controller extends Thread {

        @Override public void run() {
            while (true) {
                boolean fishEmpty = fishQ.isEmpty();
                boolean ringEmpty = ringQ.isEmpty();
                boolean knockEmpty = knockQ.isEmpty();
                boolean prizeEmpty = prizeQueue.isEmpty();

                // End condition: generators done, all queues empty, and games/prize teller free
                if (generationDone && fishEmpty && ringEmpty && knockEmpty && prizeEmpty && fishGameSem.availablePermits() == 1 && ringGameSem.availablePermits() == 1 && knockGameSem.availablePermits() == 1)
                {
                    break;
                }

                // Not really sure why I put this here, but it was in the BridgeSimulator code and I figured I'd adapt it just in case.
                //try { finishedFish.acquire(); } catch (InterruptedException ignored) {}
                //try { finishedRing.acquire(); } catch (InterruptedException ignored) {}
                //try { finishedKnock.acquire(); } catch (InterruptedException ignored) {}

            }
        }
    }

    // ---- Generators: spawn customers until deadline ----
    static class Generator extends Thread {
        // Variables
        int count;
        long startMs;
        long deadlineMs;
        // Constructor
        Generator(int count, long startMs, long deadlineMs)
        {
            this.count = count;
            this.startMs = startMs;
            this.deadlineMs = deadlineMs;
        }

        @Override public void run() {
            int rand = 0;
            for (int i = 0; i < count; i++) {
                // Keep spawning customers until deadline
                long now = System.currentTimeMillis();
                rand = new Random().nextInt(3) + 1;
                if (now - startMs >= deadlineMs)
                {
                    break;
                }

                // Randomly choose game per assignment
                Game game = null;
                if (rand == 1)
                {
                    game = Game.FISH;
                }
                else if (rand == 2)
                {
                    game = Game.RING;
                }
                else if (rand == 3)
                {
                    game = Game.KNOCK;
                }

                // Update number of spawned customers. Don't forget to protect with some kind of lock.
                statsLock.lock();
                try
                {
                    spawnedCustomers++;
                }
                finally
                {
                    statsLock.unlock();
                }

                // instantiate Customer type as a thread and start it
                Customer c = new Customer(i + 1, game, now);
                new CustomerWorker(c).start();

                // Random arrival gap in [0, 1] ms (uniform via coin flip). Random gap here and elseware or just here
                try
                {
                    Thread.sleep(rand);
                }
                catch (InterruptedException ignored) {}
            }
        }
    }
    // ---- Main: parse args, start threads, wait, print report ----
    public static void main(String[] args) {
        // Default values if no arguments on command line
        int simSeconds = 200;
        int numCustomers = 100;
        int maxGameCust = 5;
        int maxWaitCust = 50;
        
        // If 4 arguments on command line, use them.
        if (args.length == 4) {
            simSeconds = parseInt(args[0]);
            numCustomers = parseInt(args[1]);
            maxGameCust = parseInt(args[2]);
            maxWaitCust = parseInt(args[3]);
        }
        else if (args.length !=0) {
            System.out.println("Usage: java Carnival <simulation time> <number of customers> <max customers in game> <max customers in waiting area>");
            return;
        } else {
            System.out.println("Using defaults.");
        }
            
        System.out.println("Simulation time = " + simSeconds + ", Number of Customers = " + numCustomers + ", Max in Game = " + maxGameCust + ", and Max in Waiting = " + maxWaitCust);

        if (simSeconds < 0 || numCustomers < 0 || maxGameCust < 0 || maxWaitCust < 0) {
            System.out.println("All arguments must be non-negative integers.");
            return;
        }
        
        // Instantiate semaphores.
        fishQueueSem = new Semaphore(maxGameCust, true);
        ringQueueSem = new Semaphore(maxGameCust, true);
        knockQueueSem = new Semaphore(maxGameCust, true);
        waitingAreaSem = new Semaphore(maxWaitCust, true);
        prizeTellerSem = new Semaphore(10, true);
        prizeQueueSem = new Semaphore(numCustomers, true);

        long startMs    = System.currentTimeMillis();
        long deadlineMs = simSeconds * MS_PER_SIM_SECOND;

        log("Simulation starts for " + simSeconds + " seconds (1 ms = 1 simulated second).");

        // Controller. Completely useless code.
        Controller controller = new Controller();
        controller.start();

        // Generators
        Thread genCustomers   = new Generator(numCustomers,   startMs, deadlineMs);
        genCustomers.start();

        // Let simulation time elapse
        try { Thread.sleep(deadlineMs); } catch (InterruptedException ignored) {}

        // Stop generating (threads exit naturally on deadline check)
        try { genCustomers.join(); } catch (InterruptedException ignored) {}
        generationDone = true;

        // Drain remaining queued customers
        try { controller.join(); } catch (InterruptedException ignored) {}

        try { Thread.sleep(100); } catch (InterruptedException ignored) {}

        // Final report
        int totalReq = numCustomers;
        statsLock.lock();
        try {
            log("\nSimulation concludes after " + simSeconds + " seconds. Final report:");
            log("  Total requested: " + totalReq);
            log("  Spawned before deadline: " + spawnedCustomers);
            log("  Customers Served: " + finishedCount);
            log("  Turned away (waiting full): " + turnedAwayCount);
        } finally { statsLock.unlock(); }
    }

    private static int parseInt(String s) {
        try { return Integer.parseInt(s.trim()); }
        catch (Exception e) { return -1; }
    }
}