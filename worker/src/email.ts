// @ts-ignore
import nodemailer from "nodemailer";

const transport = nodemailer.createTransport({
    host: process.env.SMTP_HOST,
    port: 587,
    secure: false, // upgrade later with STARTTLS
    auth: {
        user: process.env.SMTP_USERNAME,
        pass: process.env.SMTP_APIKEY,
    },
});

// @ts-ignore
export async function sendEmail(to: string, body: string) {
    await transport.sendMail({
        from: "zapierPro@testing.project.com",
        sender: "zapierPro@testing.project.com",
        to,
        subject: "Hello from Zapier",
        text: body
    })
}