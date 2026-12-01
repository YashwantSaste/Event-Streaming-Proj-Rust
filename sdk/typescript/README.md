# EventStream TypeScript SDK

TypeScript and Node.js client for the Event Streaming cluster. Node.js 20 or newer is required.

## Install

```bash
npm install @eventstream/sdk
```

## Gateway client

```ts
import { connect, recordText } from "@eventstream/sdk";

const client = connect("http://127.0.0.1:8080", "your-access-token");
await client.admin.createTopic("orders", { partition_count: 3 });

const stored = await client.producer().send("orders", "placed", "customer-7");
console.log(stored.partition, stored.offset);

const consumer = await client.consumer("order-readers", ["orders"]);
for await (const record of consumer.records()) {
  console.log(recordText(record));
  await consumer.commit();
}
```

## Direct broker client

```ts
import { native, recordText } from "@eventstream/sdk";

const client = new native.NativeClient("127.0.0.1:9092");
await client.admin.createTopic("orders", { partition_count: 3 });
await client.producer().send("orders", "placed", "customer-7");

const consumer = client.consumer("order-readers", ["orders"]);
for await (const record of consumer.records()) {
  console.log(recordText(record));
  await consumer.commit();
}
```

The direct client needs the broker `json` wire protocol enabled. The gateway client is the
recommended default because it also exposes health, metrics, broker views, and configuration.
