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
 * The Source alternates a large and a small task. The Sink checks that each
 * task arrives complete and with the right size.
 *
 * NOTE: the receiver is the FastFlow node that reads the tasks from the network
 *       in G2 and passes them to the Sink. This test checks two things:
 *
 *       1. The receiver asks MTCL, the communication library, for the size of the
 *          next task, then reads the task. While a large task is still arriving,
 *          the answer is always the size of that large task. So the receiver
 *          must finish reading it before it asks for the size of the next one.
 *          Otherwise it reads the small task with the size of the large one.
 *
 *       2. After each task, the receiver replaces its buffer with a new one, as
 *          large as that task. It must also update the buffer size it has saved.
 *          Otherwise it thinks that the next large task fits in the small buffer.
 */

#include <ff/dff.hpp>
#include <iostream>
#include <string>

using namespace ff;

#define NUMBER_OF_TASKS 3000
#define LARGE_TASK_SIZE 400'000
#define SMALL_TASK_SIZE 100

// First node, it runs in G1.
// It generates all the tasks and then terminates.
struct Source : ff_monode_t<std::string> {
	std::string *svc(std::string *) {
		for (long taskIndex = 0; taskIndex < NUMBER_OF_TASKS; taskIndex++) {
			if (taskIndex % 2 == 0)
				ff_send_out(new std::string(LARGE_TASK_SIZE, 'L'));
			else
				ff_send_out(new std::string(SMALL_TASK_SIZE, 'S'));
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
			expectedTask = std::string(LARGE_TASK_SIZE, 'L');
		else
			expectedTask = std::string(SMALL_TASK_SIZE, 'S');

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
