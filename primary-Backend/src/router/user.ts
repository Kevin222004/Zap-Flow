import {Router} from "express";
import {authMiddleware} from "./middleware";
import {SigninSchema, SignupSchema} from "../types";
import {prismaClient} from "../db";
import jwt from "jsonwebtoken";
import {JWT_PASSWORD} from "../config";
const router = Router();

// @ts-ignore
// @ts-ignore
router.post("/signup", async (req, res) => {
    const body = req.body;
    const parsedData = SignupSchema.safeParse(body);


    if (!parsedData.success) {
        return res.status(411).json({error: "Invalid request data"});
    }

    // @ts-ignore
    const userExists = await prismaClient.user.findFirst({
        where: {
            email: parsedData.data.username
        }
    })

    if (userExists) {
        return res.status(403).json({error: "User already exists"});
    }

    await prismaClient.user.create({
        data: {
            email: parsedData.data.username,
            // storing it in the plain text for now, later we will hash it
            password: parsedData.data.password,
            name: parsedData.data.name
        }
    })

    // await sendEmail()

    res.status(200).json({
        message: "User created successfully please verify your email"
    })

});

router.post("/signin", async (req, res) => {
    const body = req.body;
    console.log(body);
    const parsedData = SigninSchema.safeParse(body);
    console.log(parsedData);
    // @ts-ignore
    if (!parsedData.success) {
        return res.status(411).json({error: "Invalid request data"});
    }

    // @ts-ignore
    const user = await prismaClient.user.findFirst({
        where: {
            email: parsedData.data.username,
            password: parsedData.data.password
        }
    })

    if (!user) {
        return  res.status(403).json({error: "Invalid credentials"});
    }

    // sign a jwt token and send it back
    // @ts-ignore
    const token = jwt.sign({id: user.id,
    }, JWT_PASSWORD);

    res.status(200).json({
        token
    })

});


// @ts-ignore
router.post("/user", authMiddleware, async (req, res) => {
    // @ts-ignore
    const id = req.id;
    const user = await prismaClient.user.findFirst({
        where: {
            id
        },
        select: {
            name: true,
            email: true
        }
    })

    return res.status(200).json({
        user
    })
});

export const userRouter = router;

