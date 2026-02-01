import { Request, Response, NextFunction } from "express";
import {JWT_PASSWORD} from "../config";
import jwt from "jsonwebtoken";

export function authMiddleware(
    req: Request,
    res: Response,
    next: NextFunction
) {

    const token = req.headers.authorization;

    if (!token) {
        return res.status(401).json({ message: "you are not logged in" });
    }

    try {
        const payload = jwt.verify(token, JWT_PASSWORD) as any;
        if (payload) {
            // @ts-ignore
            req.id = payload.id;
            next();
        }
    }
    catch (error) {
        return res.status(401).json({ message: "you are not logged in" });
    }
}
