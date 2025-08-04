const express = require('express');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const amqp = require('amqplib');
const path = require('path');

const PROTO_PATH = path.join(__dirname, '../../proto/task.proto');
const packageDef = protoLoader.loadSync(PROTO_PATH);
const grpcObj = grpc.loadPackageDefinition(packageDef);
const taskPackage = grpcObj.task;

// gRPC client pentru Scheduler service
//const schedulerClient = new taskPackage.TaskService('scheduler-service:50051', grpc.credentials.createInsecure());

const schedulerHost = process.env.SCHEDULER_SERVICE_HOST || 'localhost';
const schedulerPort = process.env.SCHEDULER_SERVICE_PORT || '50051';

const schedulerClient = new taskPackage.TaskService(
  `${schedulerHost}:${schedulerPort}`, grpc.credentials.createInsecure()
);




const app = express();
app.use(express.json());

const RABBITMQ_URL = 'amqp://localhost';
const EXCHANGE = 'task_events';

let channel;

async function setupRabbitMQ() {
  const connection = await amqp.connect(RABBITMQ_URL);
  channel = await connection.createChannel();
  await channel.assertExchange(EXCHANGE, 'fanout', { durable: false });
  console.log('API service connected to RabbitMQ');
}

setupRabbitMQ().catch(console.error);

// Endpoint: Creează task (sincron, prin gRPC)
app.post('/tasks', (req, res) => {
  console.log('Received create task request:', req.body);
  const { name } = req.body;
  if (!name) {
    console.log('Name is missing in request body');
    return res.status(400).json({ error: 'Name is required' });
  }

  schedulerClient.CreateTask({ name }, (err, response) => {
    if (err) {
      console.error('gRPC CreateTask error:', err);
      return res.status(500).json({ error: err.message });
    }
    console.log('gRPC CreateTask response:', response);
    res.json(response);
  });
});


// Endpoint: Șterge task (sincron, prin gRPC)
app.delete('/tasks/:id', (req, res) => {
  const id = req.params.id;
  schedulerClient.DeleteTask({ id }, (err, response) => {
    if (err) return res.status(500).json({ error: err.message });
    res.json(response);
  });
});

// Endpoint: Obține toate taskurile (sincron, prin gRPC)
app.get('/tasks', (req, res) => {
  schedulerClient.GetAllTasks({}, (err, response) => {
    if (err) return res.status(500).json({ error: err.message });
    res.json(response.tasks);
  });
});

// Endpoint: Obține taskurile care rulează (sincron, prin gRPC)
app.get('/tasks/running', (req, res) => {
  schedulerClient.GetRunningTasks({}, (err, response) => {
    if (err) return res.status(500).json({ error: err.message });
    res.json(response.tasks);
  });
});

// Endpoint: Schedule task (async, prin RabbitMQ)
app.post('/tasks/:id/schedule', async (req, res) => {
  const id = req.params.id;
  const msg = JSON.stringify({ action: 'schedule', id });

  try {
    channel.publish(EXCHANGE, '', Buffer.from(msg));
    res.json({ message: `Scheduled task ${id}` });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Endpoint: Unschedule task (async, prin RabbitMQ)
app.post('/tasks/:id/unschedule', async (req, res) => {
  const id = req.params.id;
  const msg = JSON.stringify({ action: 'unscheduled', id });

  try {
    channel.publish(EXCHANGE, '', Buffer.from(msg));
    res.json({ message: `Unscheduled task ${id}` });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

const PORT = 3000;
app.listen(PORT, () => {
  console.log(`API service listening on port ${PORT}`);
});
