# Industrial-Processing-System-API

## Overview

Industrial Processing System API is a thread-safe producer-consumer system for asynchronous processing of industrial jobs. The system supports:

- Concurrent job execution using multiple workers
- Priority-based scheduling
- Asynchronous processing with Task
- Event-driven notifications
- Retry and timeout mechanisms
- XML-based configuration
- Periodic XML reporting
- Thread-safe access to shared resources

## Architecture

The system is based on the producer-consumer pattern.

### Producers

Producer threads continuously create and submit new jobs to the system.

### Consumers (Workers)

Worker tasks remove jobs from a priority queue and process them asynchronously.

### ProcessingSystem

The central service responsible for:

- Receiving jobs
- Managing the priority queue
- Executing jobs
- Tracking results
- Generating reports
- Raising events

