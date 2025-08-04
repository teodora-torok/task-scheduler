const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const amqp = require('amqplib');
const { v4: uuidv4 } = require('uuid');
const path = require('path');

const PROTO_PATH = path.join(__dirname, '../../proto/task.proto');

const packageDef = protoLoader.loadSync(PROTO_PATH);
const grpcObj = grpc.loadPackageDefinition(packageDef);
const taskPackage = grpcObj.task;

const tasks = new Map();

const server = new grpc.Server();

server.addService(taskPackage.TaskService.service, {
  CreateTask: (call, callback) => {
    const id = uuidv4();
    const task = { id, name: call.request.name, isRunning: false };
    tasks.set(id, task);
    console.log('Task created:', task);
    callback(null, { message: 'Task created' });
  },

  DeleteTask: (call, callback) => {
    if (tasks.has(call.request.id)) {
      tasks.delete(call.request.id);
      console.log(`Task deleted: ${call.request.id}`);
      callback(null, { message: 'Task deleted' });
    } else {
      callback(null, { message: 'Task not found' });
    }
  },

  GetAllTasks: (_, callback) => {
    callback(null, { tasks: Array.from(tasks.values()) });
  },

  GetRunningTasks: (_, callback) => {
    const running = Array.from(tasks.values()).filter(t => t.isRunning);
    callback(null, { tasks: running });
  },
});

const PORT = '0.0.0.0:50051';

server.bindAsync(PORT, grpc.ServerCredentials.createInsecure(), () => {
  server.start();
  console.log(`Scheduler service running on ${PORT}`);
});

// RabbitMQ setup for listening async schedule/unschedule

const EXCHANGE = 'task_events';

async function listenToRabbitMQ() {
  try {
    const connection = await amqp.connect('amqp://localhost');
    const channel = await connection.createChannel();
    await channel.assertExchange(EXCHANGE, 'fanout', { durable: false });
    const q = await channel.assertQueue('', { exclusive: true });
    await channel.bindQueue(q.queue, EXCHANGE, '');

    channel.consume(q.queue, (msg) => {
      const content = msg.content.toString();
      const { id, action } = JSON.parse(content);

      if (!tasks.has(id)) {
        console.log(`Received ${action} for unknown task id ${id}`);
        return;
      }

      const task = tasks.get(id);
      if (action === 'schedule') {
        task.isRunning = isRunning;
      } else if (action === 'unschedule') {
        task.isRunning = false;
      }
      tasks.set(id, task);
      console.log(`Task ${id} updated isRunning=${task.isRunning}`);
    }, { noAck: true });

    console.log('Scheduler service connected to RabbitMQ and listening for task events.');
  } catch (err) {
    console.error('RabbitMQ connection error:', err);
  }
}

listenToRabbitMQ();
