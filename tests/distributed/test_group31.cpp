/*
 * FastFlow concurrent network:
 *
 *    Source --> Sink
 *
 *  /<---- pipe ---->/
 *
 * distributed version:
 *
 *     G1            G2
 *   --------      ------
 *  | Source | -->| Sink |
 *   --------      ------
 *
 * The Source sends large tasks to a slow Sink. The Sink checks that all the tasks
 * arrive complete, including the last ones.
 *
 * NOTE: the sender is the FastFlow node that takes the tasks from the Source and
 *       writes them to the network in G1. The receiver is the FastFlow node that
 *       reads them in G2 and passes them to the Sink.
 *
 *       The sender does not wait for a task to be sent before it takes the next
 *       one. So when the Source ends, the last tasks may still be waiting to be
 *       sent. The sender must finish sending them before it closes the
 *       connection. Otherwise only a part of the last task may arrive. The rest
 *       of the buffer may still contain an old task, so the size is right but
 *       the content is wrong.
 */

// Limit the queues between the nodes to 2 tasks. The Sink is slow, so the queues
// in G2 fill up and G2 stops reading from the network. This way it is likely that
// the sender in G1 still has tasks to send when the Source ends.
#define FF_BOUNDED_BUFFER
#define DEFAULT_BUFFER_CAPACITY 2

#include <ff/dff.hpp>
#include <iostream>
#include <string>

using namespace ff;

#define NUMBER_OF_TASKS 100
// The tasks must be large, to have some of them still waiting at the end, but at
// most SINGLE_SEND_SIZE_THRESHOLD (512KB): the sender waits for larger tasks to be
// sent, so nothing would be left to send at the end.
#define TASK_SIZE 500'000
#define WORK_TIME 5000 // microseconds of work for each task

// Consecutive tasks contain different letters. The receiver reuses the memory of
// old tasks: with the same letter, an incomplete task could look correct.
static inline char letterOfTask(long taskIndex) {
	return 'a' + (taskIndex % 26);
}

// First node, it runs in G1.
// It generates all the tasks and then terminates.
struct Source : ff_monode_t<std::string> {
	std::string *svc(std::string *) {
		for (long taskIndex = 0; taskIndex < NUMBER_OF_TASKS; taskIndex++) {
			ff_send_out(new std::string(TASK_SIZE, letterOfTask(taskIndex)));
		}
		return EOS;
	}
};

// Second node, it runs in G2.
// It checks every task received from the network.
struct Sink : ff_minode_t<std::string> {

	long numberOfReceivedTasks = 0;

	std::string *svc(std::string *receivedTask) {
		usleep(WORK_TIME); // simulate a slow Sink

		// There is one Source, one Sink and one TCP connection between them, and
		// the queues are FIFO.
		// The tasks arrive in the order they were sent.
		std::string expectedTask(TASK_SIZE, letterOfTask(numberOfReceivedTasks));

		if (receivedTask->size() != expectedTask.size()) {
			std::cerr << "ERROR: task " << numberOfReceivedTasks
			          << " has the wrong size: received " << receivedTask->size()
			          << " bytes, expected " << expectedTask.size()
			          << " bytes\n";
			abort();
		}
		if (*receivedTask != expectedTask) {
			std::cerr << "ERROR: task " << numberOfReceivedTasks
			          << " has the right size, but the wrong content\n";
			abort();
		}
		numberOfReceivedTasks++;
		delete receivedTask;
		return GO_ON; // wait for the next task
	}

	// check that no task is missing
	void svc_end() {
		if (numberOfReceivedTasks != NUMBER_OF_TASKS) {
			std::cerr << "ERROR: received " << numberOfReceivedTasks
			          << " tasks, expected " << NUMBER_OF_TASKS << "\n";
			abort();
		}
		ff::cout << "RESULT OK, received " << numberOfReceivedTasks
		         << " tasks\n";
	}
};

int main(int argc, char *argv[]) {
	// read the group to run and the configuration file from the command line
	if (DFF_Init(argc, argv) < 0) {
		error("DFF_Init\n");
		return -1;
	}

	// build the pipeline: Source --> Sink
	ff_pipeline pipeline;
	Source source;
	Sink sink;
	pipeline.add_stage(&source);
	pipeline.add_stage(&sink);

	// groups assignment
	source.createGroup("G1");
	sink.createGroup("G2");

	// run the group of this process and wait for its termination
	if (pipeline.run_and_wait_end() < 0) {
		error("running the main pipe\n");
		return -1;
	}
	return 0;
}
