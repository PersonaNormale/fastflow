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
 * The Source alternates a small and a large task. The Sink checks that each
 * task arrives complete and with the right size.
 *
 * NOTE: the sender is the FastFlow node that takes the tasks from the Source and
 *       writes them to the network in G1. The code is almost the same as
 *       test_group29, but here batchSize is 4: the sender keeps the small tasks
 *       in a buffer, to send up to 4 of them together.
 *
 *       Here a large task always follows a small one. So the sender first sends
 *       the buffer with the small task, then the large task alone. The network
 *       may still be reading that buffer, so the sender must take another one
 *       for the large task. Otherwise it overwrites the small task.
 */

#include <ff/dff.hpp>
#include <iostream>
#include <string>

using namespace ff;

#define NUMBER_OF_TASKS 1000
#define SMALL_TASK_SIZE 100
// The large task must be at least DEFAULT_BATCH_BYTE_SIZE (64KB), otherwise the
// sender puts it in the buffer with the small task, and the bug does not appear.
#define LARGE_TASK_SIZE 400'000

// First node, it runs in G1.
// It generates all the tasks and then terminates.
struct Source : ff_monode_t<std::string> {
	std::string *svc(std::string *) {
		for (long taskIndex = 0; taskIndex < NUMBER_OF_TASKS; taskIndex++) {
			if (taskIndex % 2 == 0)
				ff_send_out(new std::string(SMALL_TASK_SIZE, 'S'));
			else
				ff_send_out(new std::string(LARGE_TASK_SIZE, 'L'));
		}
		return EOS;
	}
};

// Second node, it runs in G2.
// It checks every task received from the network.
struct Sink : ff_minode_t<std::string> {

	long numberOfReceivedTasks = 0;

	std::string *svc(std::string *receivedTask) {
		// There is one Source, one Sink and one TCP connection between them, and
		// the queues are FIFO.
		// The tasks arrive in the order they were sent.
		std::string expectedTask;
		if (numberOfReceivedTasks % 2 == 0)
			expectedTask = std::string(SMALL_TASK_SIZE, 'S');
		else
			expectedTask = std::string(LARGE_TASK_SIZE, 'L');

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
