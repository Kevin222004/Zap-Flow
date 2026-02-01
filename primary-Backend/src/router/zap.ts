import { Router } from "express";
import { authMiddleware } from "./middleware";
import {zapCreateSchema} from "../types";
import {prismaClient} from "../db";
const router = Router();

router.post("/", authMiddleware, async (req, res) => {
    // @ts-ignore
    const id: string = req.id;
    const body = req.body;
    const parsedData = zapCreateSchema.safeParse(body);

    if (!parsedData.success) {
        return res.status(411).json({
            message: "Incorrect inputs"
        });
    }

    const zapId = await prismaClient.$transaction(async tx => {
        const zap = await prismaClient.zap.create({
            data: {
                userId: parseInt(id),
                triggerId: "",
                actions: {
                    create: parsedData.data.actions.map((x, index) => ({
                        actionId: x.availableActionId,
                        sortingOrder: index,
                        metadata: x.actionMetadata
                    }))
                }
            }
        })

        const trigger = await tx.trigger.create({
            data: {
                triggerId: parsedData.data.availableTriggerId,
                zapId: zap.id,
            }
        });

        await tx.zap.update({
            where: {
                id: zap.id
            },
            data: {
                triggerId: trigger.id
            }
        })

        return zap.id;

    })
    return res.json({
        zapId
    })
})
//
//
// // create a fresh zap
// router.post("/", authMiddleware, async (req, res) => {
//     const body = req.body;
//     const parsedData = zapCreateSchema.safeParse(body);
//
//     if (!parsedData.success) {
//         return res.status(411).json({ error: "Invalid request data" });
//     }
//
//     try {
//         const zapid = await prismaClient.$transaction(async tx => {
//             const zap = await prismaClient.zap.create({
//                 data: {
//                     // @ts-ignore
//                     userId: parseInt(req.id),
//                     triggerId: "",
//                     actions: {
//                         create: parsedData.data.actions.map((x, index) => ({
//                             actionId: x.availableActionId,
//                             sortingOrder: index,
//                             metadata: x.actionMetadata
//                         }))
//                     }
//                 }
//             })
//             const trigger = await tx.trigger.create({
//                 data: {
//                     triggerId: parsedData.data.availableTriggerId,
//                     zapId: zap.id,
//                 }
//             });
//             await prismaClient.zap.update({
//                 where: {
//                     id: zap.id
//                 },
//                 data: {
//                     triggerId: trigger.id
//                 }
//             })
//             return zap.id;
//
//         })
//
//         res.status(200).json({
//             zapId: zapid
//         })
//     } catch (error) {
//         console.error(error);
//         res.status(500).json({
//             error: "Something went wrong, failed to create zap"
//         })
//     }
//
//
// });

// get all zaps for a user
router.get("/", authMiddleware, async (req, res) => {
    // @ts-ignore
    const id = req.id;

    const zaps = await prismaClient.zap.findMany({
        where: {
            userId: id
        },
        include: {
            actions: {
                include: {
                    type: true
                }
            },
            trigger: {
                include: {
                    type: true
                }
            }
        }
    });

    res.json({
        zaps: zaps,
    })
});

// specific zap information
router.get("/:zapId", authMiddleware, async (req, res) => {
    // @ts-ignore
    const id = req.id;
    const zapId = req.params.zapId;

    const zap = await prismaClient.zap.findFirst({
        // @ts-ignore
        where: {
            id: zapId,
            userId: id
        },
        include: {
            actions: {
                include: {
                    type: true
                }
            },
            trigger: {
                include: {
                    type: true
                }
            }
        }
    });

    res.json({
        zap: zap,
    })
});

export const zapRouter = router;
