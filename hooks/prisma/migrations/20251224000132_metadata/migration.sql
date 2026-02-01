/*
  Warnings:

  - You are about to drop the column `endedAt` on the `ZapRun` table. All the data in the column will be lost.
  - You are about to drop the column `startedAt` on the `ZapRun` table. All the data in the column will be lost.
  - You are about to drop the column `status` on the `ZapRun` table. All the data in the column will be lost.
  - Added the required column `metaData` to the `ZapRun` table without a default value. This is not possible if the table is not empty.

*/
-- AlterTable
ALTER TABLE "ZapRun" DROP COLUMN "endedAt",
DROP COLUMN "startedAt",
DROP COLUMN "status",
ADD COLUMN     "metaData" JSONB NOT NULL;
