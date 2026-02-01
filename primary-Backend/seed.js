"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
const client_1 = require("@prisma/client");
const prismaClient = new client_1.PrismaClient();
async function main() {
    await prismaClient.availableAction.create({
        data: {
            id: "email",
            name: "Email",
            image: "https://cdn.pixabay.com/photo/2016/01/26/17/15/gmail-1162901_1280.png"
        }
    });
    await prismaClient.availableAction.create({
        data: {
            id: "send-sol",
            name: "Solana",
            image: "https://t4.ftcdn.net/jpg/10/07/56/63/360_F_1007566365_53UZszxYkvhblIWuMPfBmwQezeDryXeg.jpg"
        }
    });
    await prismaClient.availableTrigger.create({
        data: {
            id: "webhook",
            name: "Webhook",
            image: "https://encrypted-tbn0.gstatic.com/images?q=tbn:ANd9GcSVQtyw3YP4pW8owoHsGyCI2o8POL2m7Hf9NA&s"
        }
    });
}
//# sourceMappingURL=seed.js.map