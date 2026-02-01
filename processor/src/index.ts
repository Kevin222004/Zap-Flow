// @ts-ignore
import {PrismaClient} from "@prisma/client";
// @ts-ignore
import {Kafka} from "kafkajs";

const client = new PrismaClient();

const kafka = new Kafka({
  clientId: "outbox-processor",
  brokers: ["localhost:9092"]
})

const TOPIC_NAME = "zap-events";

async function main() {

    const producer = kafka.producer();
    await producer.connect();

    while (1) {
       const pendingRows = await client.zapRunOutbox.findMany({
           where : {},
           take: 10
       })

        await producer.send({
            topic: TOPIC_NAME,
            messages: pendingRows.map(row => ({
                value: JSON.stringify({zapRunId:row.zapRunId, stage:0})
            }))
        })

        await client.zapRunOutbox.deleteMany({
            where: {
               id: {
                   in: pendingRows.map(row => row.id)
               }
            }
        })
    }


}

main();