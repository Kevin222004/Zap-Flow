require('dotenv').config()

// @ts-ignore
import {PrismaClient} from "@prisma/client";
// @ts-ignore
import {Kafka} from "kafkajs";
// @ts-ignore
import { parse } from "./parser";
// @ts-ignore
import { sendEmail } from "./email";
// @ts-ignore
import { sendSol } from "./solana";
const prismaClient = new PrismaClient();

const kafka = new Kafka({
    clientId: "outbox-processor",
    brokers: ["localhost:9092"]
})

const TOPIC_NAME = "zap-events";

async function main() {

    const consumer = kafka.consumer({groupId:'main-worker'});
    await consumer.connect();
    const producer = kafka.producer();
    await producer.connect();

    await consumer.subscribe({
        topic: TOPIC_NAME,
        fromBeginning: true,
    });

    await consumer.run({
        autoCommit: false,
        eachMessage: async ({topic, partition, message }) => {
            console.log({
                partition,
                offset: message.offset,
                value: message.value?.toString()
            });
            // parse the value
            if (!message.value?.toString()) {
                return;
            }

            const parsedValue = JSON.parse(message.value?.toString());
            const zapRunId = parsedValue.zapRunId;
            const stage = parsedValue.stage;

            const zapRunDetails = await prismaClient.zapRun.findFirst({
                where: {
                    id: zapRunId
                },
                include: {
                    zap: {
                        include: {
                            actions: {
                                include: {
                                    type: true
                                }
                            }
                        }
                    },
                }
            });
            // @ts-ignore
            const currentAction = zapRunDetails?.zap.actions.find(x => x.sortingOrder === stage);
            console.log(currentAction);

            if (!currentAction) {
                console.log("Current action not found?");
                return;
            }

            const zapRunMetadata = zapRunDetails?.metaData;

            if (currentAction.type.id === "email") {
                // @ts-ignore
                const body = parse((currentAction.metadata as JsonObject)?.body as string, zapRunMetadata);
                // @ts-ignore
                const to = parse((currentAction.metadata as JsonObject)?.email as string, zapRunMetadata);
                console.log(`Sending out email to ${to} and ${body}`)
                await sendEmail(to, body);
                console.log("email sent")
            }

            if (currentAction.type.id === "send-sol") {
                // @ts-ignore
                const amount = parse((currentAction.metadata as JsonObject)?.amount as string, zapRunMetadata);
                // @ts-ignore
                const address = parse((currentAction.metadata as JsonObject)?.address as string, zapRunMetadata);
                console.log(`Sending out SOL of ${amount} to ${address} `);
                // await sendSol(address, amount);
            }

            //
            await new Promise(r => setTimeout(r, 500));
            // repush to the queue

            const zapId = message.value?.toString();
            // @ts-ignore
            const lastStage = (zapRunDetails?.zap.actions?.length || 1) - 1; // 1
            console.log(lastStage);
            console.log(stage);
            if (lastStage !== stage) {
                console.log("pushing back to the queue")
                await producer.send({
                    topic: TOPIC_NAME,
                    messages: [{
                        value: JSON.stringify({
                            stage: stage + 1,
                            zapRunId
                        })
                    }]
                })
            }
            console.log("processing done");

            await consumer.commitOffsets([{
                topic: TOPIC_NAME,
                partition: partition,
                offset: (parseInt(message.offset) + 1).toString()
            }])
        }
    })

}

main();
