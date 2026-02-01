// @ts-ignore
import express from "express";
// @ts-ignore
import { PrismaClient } from "@prisma/client";
const client = new PrismaClient();

const app = express();
app.use(express.json());
console.log("reach here")
// password logic we need to make sure that no random people is hitting server
app.post("/hooks/catch/:userId/:zapid", async (req, res) => {
    const userId = req.params.userId;
    const zapId = req.params.zapid;
    const body = req.body;

    console.log("reach here 1")
    // store in db a new trigger
    await client.$transaction(async () => {
        const run = await client.zapRun.create({
            data: {
                zapId: zapId,
                metaData: body
            }
        });

        await client.zapRunOutbox.create({
            data: {
                zapRunId: run.id,
            }
        })
    })


    // now we have new thing so no required to psuh to kafka as of now
    // push it to a queue (kafka/redis)


    res.json({
        message: "Hook received"
    })
})

app.listen("3000", () => {
    console.log("Server is running on port 3000");
})

