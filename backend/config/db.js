import mongoose from "mongoose";
import { attachMongoPoolMetrics } from "../utils/perfMetrics.js";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const connectDB = async () => {
  if (mongoose.connection.readyState === 1) {
    console.log("Using existing MongoDB connection");
    return;
  }

  if (!process.env.MONGO_URI) {
    console.error("MONGO_URI environment variable is not set");
    return;
  }

  for (;;) {
    try {
      await mongoose.connect(process.env.MONGO_URI, {
        serverSelectionTimeoutMS: 10_000,
      });
      attachMongoPoolMetrics(mongoose.connection.getClient());
      console.log("Successfully connected to MongoDB 👍");
      return;
    } catch (error) {
      console.error(`MongoDB connection error: ${error.message}`);
      if (process.env.NODE_ENV !== "production") {
        process.exit(1);
      }
      // In production/Kubernetes, retry until MongoDB replica set elects a primary.
      await sleep(3000);
    }
  }
};

export default connectDB;