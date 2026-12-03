import express from "express";
import multer from "multer";
import { MongoClient, ObjectId } from "mongodb";
import csv from "csv-parser";
import fs from "fs";
import XLSX from "xlsx";
import moment from "moment";
import { evaluate } from "mathjs";
import { v4 as uuidv4 } from "uuid";
import dotenv from "dotenv";
import archiver from "archiver";
import axios from "axios";
import path from "path";
import { fileURLToPath } from "url";
import zlib from "zlib";
import { promisify } from "util";
import compression from "compression";
import {
  cleanObjectForSampleData,
  loadKnownColumns,
  loadStoreIdMap,
  readUploadedFile,
  storeRecords,
  withBrandLock,
} from "./uploadProcessing.js";
import { processUploadedFile } from "./uploadPipeline.js";
import { learnProfile, loadBundledProfiles } from "./reportConverter.js";
import { AUDIT_FIELDS, auditedUpdate, hasChange, isAuditField, withoutAudit } from "./auditFields.js";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
dotenv.config({ path: path.resolve(__dirname, ".env") });

const app = express();
const gunzipAsync = promisify(zlib.gunzip);

// A bug in any single request handler (e.g. writing to a client that has
// already disconnected) can otherwise throw an unhandled rejection, which
// Node treats as fatal by default - crashing this process and every other
// user's in-flight request along with it. Log and keep running instead.
process.on("unhandledRejection", (reason) => {
  console.error("[ unhandledRejection ]", reason);
});
process.on("uncaughtException", (err) => {
  console.error("[ uncaughtException ]", err);
});

// CORS configuration
app.use((req, res, next) => {
  res.header("Access-Control-Allow-Origin", "*");
  res.header(
    "Access-Control-Allow-Headers",
    "Origin, X-Requested-With, Content-Type, Accept, Authorization"
  );
  res.header("Access-Control-Allow-Methods", "PUT, POST, PATCH, DELETE, GET, OPTIONS");
  if (req.method === "OPTIONS") {
    return res.status(200).end();
  }
  next();
});

app.use(compression({ threshold: 1024 }));
app.use(express.json({ limit: "100mb" }));
app.use(express.urlencoded({ extended: true, limit: "100mb" }));
const port = process.env.PORT || 3001;

const mongoUrl = process.env.VITE_MONGO_URL;
const dbName = "transactionsDB";
const brandsDbName = "brandsDB";

const upload = multer({
  dest: "./Uploads/",
  fileFilter: (req, file, cb) => {
    const allowedTypes = [
      "text/csv",
      "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
      "application/vnd.ms-excel",
    ];
    const ext = file.originalname.split(".").pop().toLowerCase();
    if (
      allowedTypes.includes(file.mimetype) ||
      ["csv", "xlsx", "xls"].includes(ext)
    ) {
      cb(null, true);
    } else {
      cb(new Error("Only CSV, XLSX, and XLS files are allowed"));
    }
  },
});

// Cheque sheet files: .csv/.txt, or the same gzipped by the browser (large
// files are compressed before upload so they fit through the proxy).
const chequeUpload = multer({
  dest: "./Uploads/",
  limits: { fileSize: 300 * 1024 * 1024 },
  fileFilter: (req, file, cb) => {
    const ext = file.originalname.split(".").pop().toLowerCase();
    if (["csv", "txt", "gz"].includes(ext)) cb(null, true);
    else {
      const error = new Error("Only CSV or TXT files are allowed");
      error.status = 400;
      cb(error);
    }
  },
});

// Sample files for learning an upload profile (a report and the wanted output).
const profileUpload = multer({
  dest: "./Uploads/",
  limits: { fileSize: 100 * 1024 * 1024 },
  fileFilter: (req, file, cb) => {
    const ext = file.originalname.split(".").pop().toLowerCase();
    if (["csv", "xlsx", "xls"].includes(ext)) cb(null, true);
    else {
      const error = new Error("Only CSV, XLSX or XLS files are allowed");
      error.status = 400;
      cb(error);
    }
  },
});

// Profiles saved in the database plus the ones shipped in backend/profiles.
async function loadUploadProfiles(database) {
  let stored = [];
  try {
    stored = await database.collection("UploadProfiles").find({}).toArray();
  } catch (err) {
    console.error("Could not read UploadProfiles:", err.message);
  }
  return [...stored, ...loadBundledProfiles()];
}

let db;
let brandsDb;
let transactionsRef;
let mongoClient;
const dateIndexedBrands = new Set();

// Google Sheets Logging Function
const logToGoogleSheet = async (logData) => {
  const webhookUrl = process.env.VITE_GOOGLE_SHEET_WEBHOOK;
  if (!webhookUrl) return;
  try {
    await axios.post(webhookUrl, logData);
  } catch (err) {
    console.error("Error logging to Google Sheet:", err.message);
  }
};

let connecting = null;
let dbIsReady = false;

async function connectToMongoDB() {
  if (mongoClient && db && brandsDb) return mongoClient;
  if (connecting) return connecting;

  connecting = (async () => {
    try {
      const client = await MongoClient.connect(mongoUrl, {
        connectTimeoutMS: 30000,
        serverSelectionTimeoutMS: 15000,
        // long reads/aggregations used to be cut off after 30s
        socketTimeoutMS: 300000,
        maxPoolSize: 50,
      });
      mongoClient = client;
      db = client.db(dbName);
      brandsDb = client.db(brandsDbName);
      transactionsRef = client.db("Transactions");
      return client;
    } catch (err) {
      console.error("Error connecting to MongoDB:", {
        message: err.message,
        stack: err.stack,
      });
      mongoClient = null;
      throw err;
    } finally {
      connecting = null;
    }
  })();
  return connecting;
}

// Index creation is an optimisation, never a reason to refuse requests (a
// failing unique index used to make the whole server exit on start-up).
async function ensureIndexes() {
  const jobs = [
    () => db.collection("SampleData").createIndex({ Date: 1 }),
    () => db.collection("SampleData").createIndex({ StoreName: 1, Date: 1 }),
    () => db.collection("BMData").createIndex({ Name: 1 }),
    () => db.collection("Formats").createIndex({ name: 1 }, { unique: true }),
    () =>
      db
        .collection("Formulas")
        .createIndex({ formula: 1, column: 1, brand: 1 }, { unique: true }),
  ];
  for (const job of jobs) {
    try {
      await job();
    } catch (err) {
      console.error("Index creation skipped:", err.message);
    }
  }
}

// Resolves true once MongoDB is connected. It retries forever instead of
// exiting, so a database blip no longer takes the whole API down.
const dbReady = (async () => {
  for (let attempt = 1; ; attempt++) {
    try {
      await connectToMongoDB();
      dbIsReady = true;
      ensureIndexes();
      initializeTransactionLog();
      return true;
    } catch {
      await new Promise((resolve) =>
        setTimeout(resolve, Math.min(30000, 1000 * attempt)),
      );
    }
  }
})();

// Requests that arrive while the database is still connecting wait for it
// (up to 20s) instead of failing; after that they get a retryable 503.
async function waitForDb(req, res, next) {
  if (dbIsReady) return next();
  const ready = await Promise.race([
    dbReady,
    new Promise((resolve) => setTimeout(() => resolve(false), 20000)),
  ]);
  if (ready === true) return next();
  res.set("Retry-After", "3");
  res
    .status(503)
    .send({ message: "Database is starting, please retry in a moment" });
}

async function initializeTransactionLog() {
  try {
    await db
      .collection("TransactionLog")
      .createIndex({ transactionId: 1 }, { unique: true });
    await db
      .collection("TransactionLog")
      .createIndex({ brand: 1, status: 1, createdAt: -1 });
    await db
      .collection("TransactionLog")
      .createIndex({ createdAt: 1 }, { expireAfterSeconds: 30 * 24 * 60 * 60 });
  } catch (err) {
    console.error("Error initializing TransactionLog:", err);
  }
}

function cleanObjectForBMData(obj) {
  const cleaned = Object.keys(obj).reduce((acc, key) => {
    const cleanKey = key.trim().replace(/\s+/g, "").replace(/\./g, "_");
    let value = obj[key];

    if (typeof value === "string") {
      value = value.trim().replace(/\x00/g, "");
      if (cleanKey.toLowerCase() === "storno") {
        acc[cleanKey] = value;
        return acc;
      }
    } else if (value instanceof Date) {
      value = moment(value).format("MM-DD-YYYY");
    } else if (typeof value === "number" && !isNaN(value)) {
      if (cleanKey.toLowerCase() === "date") {
        const date = new Date((value - 25569) * 86400 * 1000);
        value = moment(date).format("MM-DD-YYYY");
      } else {
        value = value.toString();
      }
    }

    acc[cleanKey] = value;
    return acc;
  }, {});

  delete cleaned._id;
  return cleaned;
}

app.get("/api/health", (req, res) => {
  res.send({ status: "ok", db: dbIsReady, uptime: Math.round(process.uptime()) });
});
app.use(waitForDb);

{

    app.get("/api/brands", async (req, res) => {
      try {
        if (!brandsDb) {
          await connectToMongoDB();
          if (!brandsDb) throw new Error("Failed to connect to MongoDB");
        }
        const collections = await brandsDb.listCollections().toArray();
        const brandNames = collections.map((col) => col.name);
        res.send(brandNames);
      } catch (err) {
        console.error("Error fetching brands:", err);
        res.status(500).send({ message: "Error fetching brands" });
      }
    });

    app.get("/api/filter-options", async (req, res) => {
      try {
        if (!db) {
          await connectToMongoDB();
        }

        const { brand } = req.query;

        const brands = await db.collection(brandsDbName).distinct("Brand");
        const states = await db.collection("BMData").distinct("State");

        const storeMappings = await db
          .collection("BMData")
          .find(
            {
              $or: [
                { StoreNo: { $exists: true, $ne: null } },
                { storeno: { $exists: true, $ne: null } },
                { Store_No: { $exists: true, $ne: null } },
              ],
            },
            {
              projection: {
                _id: 0,
                StoreNo: 1,
                storeno: 1,
                Store_No: 1,
                State: 1,
                state: 1,
              },
            },
          )
          .toArray();

        res.send({ brands, states, storeMappings });
      } catch (err) {
        console.error("Error fetching filter options:", err);
        res.status(500).send({ message: "Error fetching filter options" });
      }
    });

    app.get("/api/formulas", async (req, res) => {
      try {
        if (!db) {
          await connectToMongoDB();
          if (!db) throw new Error("Failed to connect to MongoDB");
        }
        const formulas = await db.collection("Formulas").find({}).toArray();
        res.status(200).send(
          formulas.map((formula) => ({
            ...formula,
            _id: formula._id.toString(),
          })),
        );
      } catch (err) {
        console.error("Error retrieving formulas:", err);
        res
          .status(500)
          .send({ message: "Error retrieving formulas", error: err.message });
      }
    });

    app.post("/api/formulas", async (req, res) => {
      try {
        if (!db) {
          await connectToMongoDB();
          if (!db) throw new Error("Failed to connect to MongoDB");
        }

        const { formula, column, selected, brand } = req.body;
        if (!formula || !column || !brand) {
          return res
            .status(400)
            .send({ message: "Formula, column, and brand are required" });
        }

        if (selected) {
          await db
            .collection("Formulas")
            .updateMany(
              { brand, selected: true },
              { $set: { selected: false } },
            );
        }

        const result = await db.collection("Formulas").insertOne({
          formula,
          column,
          selected: !!selected,
          brand,
          createdAt: new Date(),
        });

        res.status(201).send({
          _id: result.insertedId.toString(),
          formula,
          column,
          selected: !!selected,
          brand,
          createdAt: new Date(),
        });
      } catch (err) {
        console.error("Error creating formula:", err);
        if (err.code === 11000) {
          return res.status(400).send({
            message: "Formula for this column and brand already exists",
          });
        }
        res
          .status(500)
          .send({ message: "Error creating formula", error: err.message });
      }
    });

    app.put("/api/formulas/:id", async (req, res) => {
      try {
        if (!db) {
          await connectToMongoDB();
          if (!db) throw new Error("MongoDB connection failed");
        }

        const formulaId = req.params.id;
        const { selected, formula, column } = req.body;

        let updateData = {};
        if (selected !== undefined) updateData.selected = selected;
        if (formula !== undefined) updateData.formula = formula;
        if (column !== undefined) updateData.column = column;

        if (selected === true) {
          const existing = await db
            .collection("Formulas")
            .findOne({ _id: new ObjectId(formulaId) });
          if (!existing)
            return res.status(404).send({ message: "Formula not found" });

          await db.collection("Formulas").updateMany(
            {
              brand: existing.brand,
              selected: true,
              _id: { $ne: new ObjectId(formulaId) },
            },
            { $set: { selected: false } },
          );
        }

        const updateResult = await db
          .collection("Formulas")
          .updateOne({ _id: new ObjectId(formulaId) }, { $set: updateData });

        if (updateResult.matchedCount === 0) {
          return res.status(404).send({ message: "Formula not found" });
        }

        const updatedFormula = await db
          .collection("Formulas")
          .findOne({ _id: new ObjectId(formulaId) });
        res.status(200).send({
          ...updatedFormula,
          _id: updatedFormula._id.toString(),
        });
      } catch (err) {
        console.error("Error toggling/updating formula:", err);
        res
          .status(500)
          .send({ message: "Error updating formula", error: err.message });
      }
    });

    app.get("/api/formats", async (req, res) => {
      try {
        if (!db) {
          await connectToMongoDB();
          if (!db) throw new Error("Failed to connect to MongoDB");
        }

        const formats = await db.collection("Formats").find({}).toArray();
        res.status(200).send(
          formats.map((format) => ({
            ...format,
            _id: format._id.toString(),
          })),
        );
      } catch (err) {
        console.error("Error retrieving formats:", err.message);
        res
          .status(500)
          .send({ message: "Error retrieving formats", error: err.message });
      }
    });

    app.post("/api/formats", async (req, res) => {
      try {
        if (!db) {
          await connectToMongoDB();
          if (!db) throw new Error("Failed to connect to MongoDB");
        }

        const formatData = req.body;
        if (!formatData.name) {
          return res.status(400).send({ message: "Format name is required" });
        }

        const validFields = [
          "name",
          "keyMappings",
          "valueMappings",
          "selectedColumns",
          "nonZeroColumns",
          "positionMappings",
          "calculationType",
          "calculatedColumnTypes",
          "calculatedColumnIsCustomString",
          "calculatedColumnNames",
          "emptyColumnNames",
          "coaTargetIifColumn",
          "bankTargetIifColumn",
          "storeSplitIifColumn",
          "memoMappingType",
          "selectedStates",
          "selectedBrands",
          "selectedStoreNames",
          "normalizedColumnMap",
          "calculatedColumns",
        ];

        const cleanedFormat = Object.keys(formatData).reduce((acc, key) => {
          if (validFields.includes(key)) {
            acc[key] = formatData[key];
          }
          return acc;
        }, {});

        if (cleanedFormat.calculatedColumns) {
          if (!Array.isArray(cleanedFormat.calculatedColumns)) {
            return res
              .status(400)
              .send({ message: "calculatedColumns must be an array" });
          }
          cleanedFormat.calculatedColumns = cleanedFormat.calculatedColumns.map(
            (col) => ({
              name: typeof col.name === "string" ? col.name : "",
              formula: typeof col.formula === "string" ? col.formula : "",
              selectedColumns: Array.isArray(col.selectedColumns)
                ? col.selectedColumns
                : [],
              calculationType:
                typeof col.calculationType === "string" &&
                ["Formula", "Answer"].includes(col.calculationType)
                  ? col.calculationType
                  : "Answer",
            }),
          );
        } else {
          cleanedFormat.calculatedColumns = [];
        }

        if (!Array.isArray(cleanedFormat.emptyColumnNames)) {
          cleanedFormat.emptyColumnNames = [];
        }

        try {
          const result = await db
            .collection("Formats")
            .insertOne(cleanedFormat);

          const createdFormat = await db
            .collection("Formats")
            .findOne({ _id: result.insertedId });
          res.status(201).send({
            ...createdFormat,
            _id: createdFormat._id.toString(),
          });
        } catch (err) {
          if (err.code === 11000) {
            const existingFormat = await db
              .collection("Formats")
              .findOne({ name: formatData.name });
            console.error(`Duplicate format name: ${formatData.name}`);
            return res.status(400).send({
              message: `Format name "${formatData.name}" already exists`,
              _id: existingFormat._id.toString(),
            });
          }
          console.error("Failed to insert format:", err.message);
          throw err;
        }
      } catch (error) {
        console.error("Error creating format:", error.message);
        res
          .status(500)
          .send({ message: "Error creating format", error: error.message });
      }
    });

    app.post(
      "/api/generate-cheque-sheet",
      chequeUpload.single("file"),
      async (req, res) => {
        try {
          if (!req.file) {
            return res.status(400).send({ message: "No file uploaded" });
          }

          if (!db) await connectToMongoDB();

          const bmData = await db
            .collection("BMData")
            .find({
              Cashpro: { $regex: /^yes$/i },
            })
            .project({
              BankAccountNo1: 1,
              BankAccountNo2: 1,
              BankAccountNo3: 1,
              BankAccountNo4: 1,
            })
            .toArray();

          const validAccounts = new Set();

          const cleanBankAccount = (accStr) => {
            if (!accStr) return "";
            let cleaned = String(accStr)
              .replace(/Acc No\s*:/i, "")
              .trim();
            if (cleaned.includes(".")) {
              cleaned = cleaned.split(".")[0];
            }
            return cleaned.replace(/[^a-zA-Z0-9]/g, "");
          };

          bmData.forEach((doc) => {
            if (doc.BankAccountNo1)
              validAccounts.add(cleanBankAccount(doc.BankAccountNo1));
            if (doc.BankAccountNo2)
              validAccounts.add(cleanBankAccount(doc.BankAccountNo2));
            if (doc.BankAccountNo3)
              validAccounts.add(cleanBankAccount(doc.BankAccountNo3));
            if (doc.BankAccountNo4)
              validAccounts.add(cleanBankAccount(doc.BankAccountNo4));
          });

          const rawBuffer = await fs.promises.readFile(req.file.path);
          const isGzip =
            rawBuffer.length > 2 && rawBuffer[0] === 0x1f && rawBuffer[1] === 0x8b;
          const fileContent = (isGzip ? await gunzipAsync(rawBuffer) : rawBuffer)
            .toString("utf8")
            .replace(/^\uFEFF/, "");
          const lines = fileContent.split(/\r?\n/);

          const outputRows = [];
          const logRows = [];

          logRows.push(
            "Account Number,Check Number,Amount,Issue Date,Indicator,Payee,Reason Removed",
          );

          for (const line of lines) {
            if (!line.trim()) continue;

            const row = line.split(/,(?=(?:(?:[^"]*"){2})*[^"]*$)/);

            if (row[0] && row[0].includes("Account Number")) continue;

            let rawAccountNum = row[0]
              ? String(row[0]).replace(/['"]/g, "").trim()
              : "";
            if (rawAccountNum.includes(".")) {
              rawAccountNum = rawAccountNum.split(".")[0];
            }
            const accountNum = rawAccountNum.replace(/[^a-zA-Z0-9]/g, "");

            const checkNum = row[1] ? row[1].replace(/['"]/g, "").trim() : "";

            const amount = row[2] ? row[2].replace(/['"]/g, "").trim() : "";

            let dateStr = row[3] ? row[3].replace(/['"]/g, "").trim() : "";
            const parsedDate = moment(
              dateStr,
              [
                "MM-DD-YYYY",
                "MM/DD/YYYY",
                "YYYY-MM-DD",
                "M/D/YYYY",
                "MM/DD/YY",
                "M/D/YY",
                "YYYY/MM/DD",
              ],
              true,
            );
            const formattedDate = parsedDate.isValid()
              ? parsedDate.format("MM/DD/YYYY")
              : dateStr;

            const indicator = row[4] ? row[4].replace(/['"]/g, "").trim() : "";
            const payee = row[5] ? row[5].trim() : "";

            const cleanedRowString = `${accountNum},${checkNum},${amount},${formattedDate},${indicator},${payee}`;

            if (validAccounts.has(accountNum)) {
              outputRows.push(cleanedRowString);
            } else {
              logRows.push(
                `${cleanedRowString},Account not matched in BMData or Cashpro != Yes`,
              );
            }
          }

          await fs.promises.unlink(req.file.path).catch(console.error);

          const archive = archiver("zip", { zlib: { level: 6 } });

          res.setHeader("Content-Type", "application/zip");
          res.setHeader(
            "Content-Disposition",
            'attachment; filename="ChequeSheets.zip"',
          );

          archive.pipe(res);
          archive.append(outputRows.join("\n"), { name: "output.csv" });
          archive.append(logRows.join("\n"), { name: "removed_log.csv" });

          await archive.finalize();
        } catch (err) {
          console.error("Error generating cheque sheets:", err);
          if (req.file) await fs.promises.unlink(req.file.path).catch(() => {});
          if (res.headersSent) return res.destroy(err);
          res
            .status(500)
            .send({ message: "Error generating sheets", error: err.message });
        }
      },
    );

    app.put("/api/formats/:id", async (req, res) => {
      try {
        if (!db) {
          await connectToMongoDB();
          if (!db) throw new Error("MongoDB connection failed");
        }

        const formatId = req.params.id;
        const formatData = req.body;
        if (!formatData.name) {
          return res.status(400).send({ message: "Format name is required" });
        }

        const validFields = [
          "name",
          "keyMappings",
          "valueMappings",
          "selectedColumns",
          "nonZeroColumns",
          "positionMappings",
          "calculationType",
          "calculatedColumnTypes",
          "calculatedColumnIsCustomString",
          "calculatedColumnNames",
          "emptyColumnNames",
          "coaTargetIifColumn",
          "bankTargetIifColumn",
          "storeSplitIifColumn",
          "memoMappingType",
          "selectedStates",
          "selectedBrands",
          "selectedStoreNames",
          "normalizedColumnMap",
          "calculatedColumns",
        ];

        const cleanedFormatData = Object.keys(formatData).reduce((acc, key) => {
          if (validFields.includes(key)) {
            acc[key] = formatData[key];
          }
          return acc;
        }, {});

        if (cleanedFormatData.calculatedColumns) {
          if (!Array.isArray(cleanedFormatData.calculatedColumns)) {
            return res
              .status(400)
              .send({ message: "calculatedColumns must be an array" });
          }
          cleanedFormatData.calculatedColumns =
            cleanedFormatData.calculatedColumns.map((col) => ({
              name: typeof col.name === "string" ? col.name : "",
              formula: typeof col.formula === "string" ? col.formula : "",
              selectedColumns: Array.isArray(col.selectedColumns)
                ? col.selectedColumns
                : [],
              calculationType:
                typeof col.calculationType === "string" &&
                ["Formula", "Answer"].includes(col.calculationType)
                  ? col.calculationType
                  : "Answer",
            }));
        } else {
          cleanedFormatData.calculatedColumns = [];
        }

        if (!Array.isArray(cleanedFormatData.emptyColumnNames)) {
          cleanedFormatData.emptyColumnNames = [];
        }

        try {
          const result = await db
            .collection("Formats")
            .updateOne(
              { _id: new ObjectId(formatId) },
              { $set: cleanedFormatData },
            );

          if (result.matchedCount === 0) {
            console.warn(`No format found with ID: ${formatId}`);
            return res.status(404).send({ message: "Format not found" });
          }

          const updatedFormat = await db
            .collection("Formats")
            .findOne({ _id: new ObjectId(formatId) });
          res.status(200).send({
            ...updatedFormat,
            _id: updatedFormat._id.toString(),
          });
        } catch (err) {
          if (err.code === 11000) {
            console.error(`Duplicate format name: ${formatData.name}`);
            const existingFormat = await db
              .collection("Formats")
              .findOne({ name: formatData.name });
            return res.status(400).send({
              message: `Format name "${formatData.name}" already exists`,
              _id: existingFormat._id.toString(),
            });
          }
          console.error("Failed to update format:", err.message);
          throw err;
        }
      } catch (error) {
        console.error("Error updating format:", error.message);
        res
          .status(500)
          .send({ message: "Error updating format", error: error.message });
      }
    });

    app.post("/api/upload", upload.array("files"), async (req, res) => {
      try {
        if (!req.files || req.files.length === 0) {
          return res.status(400).send({ message: "No files uploaded" });
        }
        const brand = req.body.brand;
        if (!brand) {
          return res.status(400).send({ message: "Brand is required" });
        }

        if (!brandsDb) await connectToMongoDB();
        const collection = brandsDb.collection(brand);

        const summary = await withBrandLock(brand, async () => {
          await collection.createIndex({ StoreName: 1, Date: 1 });
          await collection.createIndex({ Date: 1 });
          const [knownColumns, idToName, profiles] = await Promise.all([
            loadKnownColumns(collection),
            loadStoreIdMap(collection, db.collection("StoreData")),
            loadUploadProfiles(db),
          ]);
          const context = { brand, knownColumns, idToName, profiles };

          const totals = {
            inserted: 0,
            duplicates: 0,
            updated: 0,
            sheets: 0,
            skippedMissingStoreName: 0,
            skippedMissingOrInvalidDate: 0,
            skippedSamples: [],
            detectedColumns: [],
            storeIdColumn: null,
            storeColumnGuess: null,
            storeNamesResolved: 0,
            unresolvedStoreIds: new Set(),
            converted: [],
            errors: [],
          };

          for (const file of req.files) {
            const extension = file.originalname.split(".").pop().toLowerCase();
            try {
              // rows are stored in batches as they are read, so memory stays
              // flat however large the file is
              const result = await processUploadedFile(
                { path: file.path, extension, name: file.originalname },
                context,
                async (records) => {
                  const stored = await storeRecords(collection, records);
                  totals.inserted += stored.inserted;
                  totals.duplicates += stored.duplicates;
                  totals.updated += stored.updated;
                  stored.errors.forEach((e) =>
                    totals.errors.push(`${file.originalname}: ${e}`),
                  );
                },
              );

              totals.sheets += result.sheets;
              totals.skippedMissingStoreName += result.skipped.missingStoreName;
              totals.skippedMissingOrInvalidDate += result.skipped.missingOrInvalidDate;
              totals.skippedSamples.push(
                ...result.skipped.samples.map((s) => ({ file: file.originalname, ...s })),
              );
              if (totals.detectedColumns.length === 0) {
                totals.detectedColumns = result.detectedColumns.slice(0, 40);
              }
              totals.storeIdColumn = totals.storeIdColumn || result.storeIds.column;
              totals.storeColumnGuess = totals.storeColumnGuess || result.storeIds.guessedColumn;
              totals.storeNamesResolved += result.storeIds.resolved;
              result.storeIds.unresolved.forEach((id) => totals.unresolvedStoreIds.add(id));
              totals.converted.push(...result.converted);
              result.errors.forEach((e) => totals.errors.push(e));
              if (result.sheetsWithoutHeader.length > 0) {
                totals.errors.push(
                  `${file.originalname}: no header row containing a store column (StoreName, Store, Location, StoreNumber, StoreNo, ...) and a date column was found in sheet(s): ${result.sheetsWithoutHeader.join(", ")}`,
                );
              }
            } catch (err) {
              console.error(`Error processing file ${file.originalname}:`, err);
              totals.errors.push(`${file.originalname}: ${err.message}`);
            } finally {
              await fs.promises
                .unlink(file.path)
                .catch((err) =>
                  console.error(`Failed to delete file ${file.path}:`, err),
                );
            }
          }
          return totals;
        });

        const skippedCount =
          summary.skippedMissingStoreName + summary.skippedMissingOrInvalidDate;
        const nothingStored =
          summary.inserted === 0 && summary.updated === 0 && summary.duplicates === 0;

        let message;
        if (summary.inserted > 0) message = "Data uploaded successfully";
        else if (summary.duplicates > 0 || summary.updated > 0)
          message = "No new rows; all records were already stored";
        else if (skippedCount > 0)
          message = `No records were stored: ${skippedCount} row(s) had no usable ${
            summary.skippedMissingStoreName > 0 ? "StoreName" : "Date"
          }${
            summary.skippedMissingStoreName > 0 &&
            summary.skippedMissingOrInvalidDate > 0
              ? " / Date"
              : ""
          }. Columns found: ${summary.detectedColumns.join(", ") || "none"}`;
        else if (summary.errors.length > 0)
          message = `Upload failed: ${summary.errors[0]}`;
        else message = "The file contained no data rows";

        const body = {
          success: !nothingStored,
          message,
          insertedCount: summary.inserted,
          duplicateCount: summary.duplicates,
          updatedCount: summary.updated,
          skippedCount,
          skipped: {
            missingStoreName: summary.skippedMissingStoreName,
            missingOrInvalidDate: summary.skippedMissingOrInvalidDate,
            samples: summary.skippedSamples.slice(0, 5),
          },
          detectedColumns: summary.detectedColumns,
          storeIdColumn: summary.storeIdColumn,
          storeColumnGuess: summary.storeColumnGuess,
          storeNamesResolved: summary.storeNamesResolved,
          unresolvedStoreIds: [...summary.unresolvedStoreIds].slice(0, 25),
          converted: summary.converted,
          errors: summary.errors,
          sheetCount: summary.sheets,
          fileCount: req.files.length,
        };

        // Nothing stored and nothing recognised as already stored means the
        // upload did not work - say so instead of reporting success.
        res.status(nothingStored ? 422 : 200).send(body);
      } catch (err) {
        console.error("Upload error:", err);
        res
          .status(500)
          .send({ message: "Error uploading files", error: err.message });
      }
    });

    // ── Upload profiles: how a report layout is turned into the stored format ──
    app.get("/api/upload-profiles", async (req, res) => {
      try {
        const stored = (await db.collection("UploadProfiles").find({}).toArray()).map((p) => ({
          ...p,
          _id: p._id.toString(),
          origin: "database",
        }));
        const bundled = loadBundledProfiles().map((p) => ({ ...p, origin: "bundled" }));
        const brand = req.query.brand;
        res.send(
          [...stored, ...bundled]
            .filter((p) => !brand || (p.brands || []).some((b) => b === "*" || b === brand))
            .map((p) => ({
              id: p._id ?? null,
              name: p.name,
              brands: p.brands,
              origin: p.origin,
              layout: p.layout,
              columns: (p.columns || []).map((c) => c.name),
              learnedFrom: p.learnedFrom ?? null,
            })),
        );
      } catch (err) {
        res.status(500).send({ message: "Error fetching upload profiles", error: err.message });
      }
    });

    // Upload one or more sample reports ("sources") and a sample of the wanted
    // output ("target"); the mapping between them is worked out and, with
    // save=true, stored for that brand.
    app.post(
      "/api/upload-profiles/learn",
      profileUpload.fields([
        { name: "sources", maxCount: 12 },
        { name: "target", maxCount: 1 },
      ]),
      async (req, res) => {
        const files = [...(req.files?.sources || []), ...(req.files?.target || [])];
        try {
          const { brand, name } = req.body;
          const sourceFiles = req.files?.sources || [];
          const targetFile = req.files?.target?.[0];
          if (!brand || !targetFile || sourceFiles.length === 0) {
            return res.status(400).send({
              message: "A brand, at least one sample report (sources) and a sample of the wanted output (target) are required",
            });
          }

          const firstSheetRows = async (f) => {
            const ext = f.originalname.split(".").pop().toLowerCase();
            return (await readUploadedFile(f.path, ext))[0].rows;
          };
          const sources = [];
          for (const f of sourceFiles) sources.push({ rows: await firstSheetRows(f), name: f.originalname });

          const idToName = await loadStoreIdMap(
            brandsDb.collection(brand),
            db.collection("StoreData"),
          );
          const { profile, report } = learnProfile({
            sources,
            targetRows: await firstSheetRows(targetFile),
            brand,
            name: name || `${brand} report`,
            idToName,
          });

          // A profile with a column that matched nothing would store zeros for it on
          // every upload, so it is only saved when that is asked for explicitly.
          const unmatched = report.columns
            .filter((c) => String(c.status).startsWith("NOT MATCHED"))
            .map((c) => c.column);
          let saved = false;
          if (String(req.body.save) === "true" && (unmatched.length === 0 || String(req.body.force) === "true")) {
            await db
              .collection("UploadProfiles")
              .replaceOne({ name: profile.name, brands: brand }, profile, { upsert: true });
            saved = true;
          }
          res.send({
            saved,
            ...(String(req.body.save) === "true" && !saved
              ? {
                  notSavedBecause: `These columns of the sample matched no report row and would be stored as 0: ${unmatched.join(", ")}. Fix the sample, or send force=true to save anyway.`,
                }
              : {}),
            profile,
            report,
          });
        } catch (err) {
          res.status(400).send({ message: err.message });
        } finally {
          await Promise.all(files.map((f) => fs.promises.unlink(f.path).catch(() => {})));
        }
      },
    );

    app.delete("/api/upload-profiles/:id", async (req, res) => {
      try {
        const result = await db
          .collection("UploadProfiles")
          .deleteOne({ _id: new ObjectId(req.params.id) });
        res.send({ deletedCount: result.deletedCount });
      } catch (err) {
        res.status(400).send({ message: "Could not delete profile", error: err.message });
      }
    });

    app.post("/api/data", async (req, res) => {
      try {
        if (!brandsDb) {
          await connectToMongoDB();
          if (!brandsDb) throw new Error("Failed to reconnect to MongoDB");
        }

        const { startDate, endDate, brand } = req.body;
        // CreatedDate / ModifiedDate / RecordUpdated describe the record, not the
        // data: they are only returned to a caller that asks (the DCR page does)
        const includeAudit = req.body.includeAudit === true;

        if (!startDate || !endDate || !brand) {
          return res.status(400).json({
            success: false,
            message: "Start date, end date, and brand are required",
          });
        }

        const start = moment(
          startDate.trim(),
          [
            "MM-DD-YYYY",
            "M/D/YYYY",
            "MM/DD/YYYY",
            "YYYY-MM-DD",
            "M-D-YYYY",
            "MM.DD.YYYY",
            "DD-MM-YYYY",
            "D/M/YYYY",
          ],
          true,
        );

        const end = moment(
          endDate.trim(),
          [
            "MM-DD-YYYY",
            "M/D/YYYY",
            "MM/DD/YYYY",
            "YYYY-MM-DD",
            "M-D-YYYY",
            "MM.DD.YYYY",
            "DD-MM-YYYY",
            "D/M/YYYY",
          ],
          true,
        );

        if (!start.isValid() || !end.isValid()) {
          return res.status(400).json({
            success: false,
            message:
              "Invalid date format. Please use MM-DD-YYYY (e.g., 03-22-2026)",
          });
        }

        if (end.isBefore(start)) {
          return res.status(400).json({
            success: false,
            message: "End date cannot be before start date",
          });
        }

        // Stored Date values are zero-padded "MM-DD-YYYY" strings (see upload
        // parsing), so we can match them directly against an indexed field
        // instead of running $dateFromString on every document in the
        // collection on every request (that full-collection-scan approach is
        // what was causing large fetches to be extremely slow/timeout).
        if (!dateIndexedBrands.has(brand)) {
          await brandsDb.collection(brand).createIndex({ Date: 1 });
          dateIndexedBrands.add(brand);
        }

        const dateStrings = [];
        for (
          let cur = start.clone().startOf("day");
          cur.isSameOrBefore(end, "day");
          cur.add(1, "day")
        ) {
          dateStrings.push(cur.format("MM-DD-YYYY"));
        }

        const filter = { Date: { $in: dateStrings } };

        // Figure out the total count and the full column set without ever
        // pulling full documents across the wire twice. countDocuments uses
        // the Date index directly (no document fetch), and the column list
        // is computed inside MongoDB via aggregation so only a short list of
        // field names comes back over the network instead of every matching
        // document's full contents - that's what made the previous two-pass
        // version (fetch everything, twice) take 8+ minutes for ~80MB.
        console.time(`[/api/data] metadata ${brand}`);
        const [count, columnAgg] = await Promise.all([
          brandsDb.collection(brand).countDocuments(filter),
          brandsDb
            .collection(brand)
            .aggregate([
              { $match: filter },
              { $project: { arr: { $objectToArray: "$$ROOT" } } },
              { $unwind: "$arr" },
              { $group: { _id: null, keys: { $addToSet: "$arr.k" } } },
            ])
            .toArray(),
        ]);
        console.timeEnd(`[/api/data] metadata ${brand}`);
        console.log(`[/api/data] count=${count}`);
        const columnSet = new Set(
          (columnAgg[0]?.keys || []).filter((k) => k !== "_id" && !isAuditField(k)),
        );

        if (count === 0) {
          return res.status(200).json({
            success: true,
            data: [],
            message: "No records found in selected date range",
          });
        }

        // $addToSet gives no ordering guarantee, so take the remaining column
        // order from a stored document (raw key order) and append any keys
        // that only appear in other documents.
        const sampleDoc = await brandsDb.collection(brand).findOne(filter);
        const rawOrder = sampleDoc
          ? Object.keys(sampleDoc).filter((k) => columnSet.has(k))
          : [];
        const orderedColumns = [
          ...rawOrder,
          ...[...columnSet].filter((col) => !rawOrder.includes(col)),
        ];

        const priorityColumns = ["StoreName", "Date"];
        const finalColumns = [
          ...priorityColumns.filter((col) => columnSet.has(col)),
          ...orderedColumns.filter((col) => !priorityColumns.includes(col)),
        ];

        const outputColumns = includeAudit ? [...finalColumns, ...AUDIT_FIELDS] : finalColumns;

        // Writes past the socket's OS buffer just queue up inside the Node
        // process, so a plain res.write() loop still buffers the whole
        // result set in memory if the cursor produces records faster than
        // the client can drain them - it isn't real streaming. Waiting on
        // "drain" whenever write() reports backpressure caps memory at a
        // small, bounded amount regardless of dataset size.
        const writeChunk = (chunk) =>
          new Promise((resolve, reject) => {
            const ok = res.write(chunk, (err) => (err ? reject(err) : undefined));
            if (ok) resolve();
            else res.once("drain", resolve);
          });

        // Second pass: stream each normalized record straight to the socket
        // as it comes off the cursor, so peak memory stays bounded instead
        // of proportional to the entire result set.
        res.writeHead(200, { "Content-Type": "application/json" });
        await writeChunk(`{"success":true,"count":${count},"data":[`);

        console.time(`[/api/data] stream ${brand}`);
        let isFirst = true;
        let streamed = 0;
        const dataCursor = brandsDb.collection(brand).find(filter);
        for await (const record of dataCursor) {
          const normalizedRecord = { _id: record._id.toString() };
          for (const col of outputColumns) {
            normalizedRecord[col] =
              record[col] !== undefined && record[col] !== null
                ? record[col]
                : null;
          }
          await writeChunk(
            (isFirst ? "" : ",") + JSON.stringify(normalizedRecord),
          );
          isFirst = false;
          streamed++;
          if (streamed % 10000 === 0) {
            console.log(`[/api/data] streamed ${streamed}/${count}`);
          }
        }

        await writeChunk("]}");
        res.end();
        console.timeEnd(`[/api/data] stream ${brand}`);
      } catch (err) {
        console.error("[ /api/data ] Error:", err);
        if (!res.headersSent) {
          res.status(500).json({
            success: false,
            message: "Internal server error while fetching data",
            error: err.message,
          });
        } else {
          // A disconnected client (closed tab, network drop, etc.) can leave
          // the response stream already destroyed by the time we get here,
          // and calling end() on it throws. That must never escape this
          // handler uncaught - an unhandled rejection here crashes the
          // entire Node process for every user, not just this one request.
          try {
            res.end();
          } catch (_) {
            // client already gone; nothing more to do
          }
        }
      }
    });

    app.post("/api/data-update", async (req, res) => {
      try {
        const { id, updates, brand } = req.body;
        if (!id || !updates || !brand) {
          return res.status(400).send({
            message: "Invalid update request: Missing id, updates, or brand",
          });
        }

        const objectId = new ObjectId(id);
        const cleaned = cleanObjectForSampleData(updates, { keepKeys: true });
        const original = await brandsDb
          .collection(brand)
          .findOne({ _id: objectId }, { projection: Object.fromEntries(Object.keys(cleaned).map((k) => [k, 1])) });
        // a real change also records when it happened; saving the same value does not
        const result = await brandsDb
          .collection(brand)
          .updateOne(
            { _id: objectId },
            original && hasChange(original, cleaned) ? auditedUpdate(cleaned) : [{ $set: cleaned }],
          );

        if (result.matchedCount === 0)
          return res.status(404).send({ message: "Record not found" });

        res.send({
          message: "Data updated successfully",
          modifiedCount: result.modifiedCount,
        });
      } catch (err) {
        res
          .status(500)
          .send({ message: "Error updating data", error: err.message });
      }
    });

    app.post("/api/data-bulk-update", async (req, res) => {
      try {
        const { updates, brand, username } = req.body; // username from frontend
        if (
          !updates ||
          !Array.isArray(updates) ||
          updates.length === 0 ||
          !brand
        ) {
          return res
            .status(400)
            .send({ message: "Invalid bulk update request" });
        }

        const activeFormula = await db
          .collection("Formulas")
          .findOne({ brand, selected: true });
        const formulaColumnsCache = new Map();
        const now = new Date();
        const transactionId = uuidv4();
        const transactionLog = {
          transactionId,
          brand,
          operation: "bulk-update",
          status: "active",
          updates: [],
          createdAt: new Date(),
        };

        const bulkOperations = await Promise.all(
          updates.map(async ({ id, updates: newUpdates }) => {
            let objectId = new ObjectId(id);
            const cleanedUpdates = cleanObjectForSampleData(newUpdates, { keepKeys: true });
            const originalRecord = await brandsDb
              .collection(brand)
              .findOne({ _id: objectId });
            if (!originalRecord) return null;

            // LOGGING LOGIC START
            for (const colName in cleanedUpdates) {
              const oldValue = originalRecord[colName];
              const newValue = cleanedUpdates[colName];
              if (String(oldValue) !== String(newValue)) {
                await logToGoogleSheet({
                  username: username || "System",
                  brand: brand,
                  recordId: id,
                  columnName: colName,
                  oldValue: oldValue ?? "NULL",
                  newValue: newValue,
                  date: originalRecord.Date,
                  store: originalRecord.StoreName,
                });
              }
            }
            // LOGGING LOGIC END

            let additionalUpdates = {};
            if (activeFormula) {
              const { formula, column } = activeFormula;
              let expression = formula;
              let resultIsString = false;
              let formulaColumns = formulaColumnsCache.get(formula);
              if (!formulaColumns) {
                formulaColumns = [];
                Object.keys(originalRecord).forEach((key) => {
                  const escapedKey = key.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
                  const regex = new RegExp(
                    `(^|[\\s+\\-*/%\\(])\\s*(${escapedKey})\\s*([\\s+\\-*/%\\)]|$)`,
                    "gi",
                  );
                  if (regex.test(formula)) formulaColumns.push({ key, regex });
                });
                formulaColumnsCache.set(formula, formulaColumns);
              }

              formulaColumns.forEach(({ key }) => {
                let cellValue =
                  key in cleanedUpdates
                    ? cleanedUpdates[key]
                    : originalRecord[key];
                cellValue =
                  cellValue === null || cellValue === "" ? 0 : cellValue;
                if (typeof cellValue === "string") {
                  const parsed = parseFloat(cellValue.replace(/[^0-9.-]/g, ""));
                  if (isNaN(parsed)) {
                    resultIsString = true;
                    cellValue = `"${cellValue}"`;
                  } else cellValue = parsed;
                }
                const escapedKey = key.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
                const regex = new RegExp(
                  `(^|[\\s+\\-*/%\\(])\\s*(${escapedKey})\\s*([\\s+\\-*/%\\)]|$)`,
                  "g",
                );
                expression = expression.replace(regex, `$1${cellValue}$3`);
              });

              try {
                let result = resultIsString
                  ? expression.replace(/"/g, "")
                  : Number(parseFloat(evaluate(expression)).toFixed(2));
                additionalUpdates[column] = result;
              } catch (e) {
                additionalUpdates[column] = 0;
              }
            }

            const allUpdates = { ...cleanedUpdates, ...additionalUpdates };
            transactionLog.updates.push({
              id,
              // the audit fields are not part of what undo restores
              originalValues: withoutAudit(originalRecord),
              newValues: allUpdates,
            });

            return {
              updateOne: {
                filter: { _id: objectId },
                update: hasChange(originalRecord, allUpdates)
                  ? auditedUpdate(allUpdates, now)
                  : { $set: allUpdates },
              },
            };
          }),
        );

        await db.collection("TransactionLog").insertOne(transactionLog);
        const result = await brandsDb
          .collection(brand)
          .bulkWrite(bulkOperations.filter((op) => op !== null));
        res.send({
          message: "Bulk update completed",
          modifiedCount: result.modifiedCount,
          transactionId,
        });
      } catch (err) {
        res.status(500).send({
          message: "Error performing bulk update",
          error: err.message,
        });
      }
    });

    app.post("/api/clear-transaction-logs", async (req, res) => {
      try {
        const { brand } = req.body;
        const result = await db
          .collection("TransactionLog")
          .deleteMany({ brand });
        res.send({
          message: `Cleared ${result.deletedCount} logs`,
          deletedCount: result.deletedCount,
        });
      } catch (err) {
        res.status(500).send({ message: "Error clearing logs" });
      }
    });

    app.post("/api/data-calculated-column", async (req, res) => {
      try {
        const { column, updates, isNewColumn, brand, username } = req.body;
        if (!column || !Array.isArray(updates) || updates.length === 0 || !brand) {
          return res.status(400).send({ message: "Invalid request: column, updates array, and brand are required" });
        }

        const transactionId = uuidv4();
        const now = new Date();

        // ── STEP 1: Batch-read all original records in ONE query ──────────────
        const objectIds = updates.map(({ _id }) => new ObjectId(_id));
        const originalRecords = await brandsDb
          .collection(brand)
          .find(
            { _id: { $in: objectIds } },
            { projection: { [column]: 1, Date: 1, StoreName: 1 } }
          )
          .toArray();

        // Build a map for O(1) lookup: stringId -> record
        const originalMap = new Map(
          originalRecords.map((r) => [r._id.toString(), r])
        );

        // ── STEP 2: Build transaction log entries + bulkWrite ops ─────────────
        const transactionLogUpdates = [];
        const bulkOps = [];
        const logPromises = []; // fire-and-forget: don't await each log

        for (const { _id, value } of updates) {
          const original = originalMap.get(_id);
          const originalValue = original ? original[column] : null;

          transactionLogUpdates.push({
            id: _id,
            originalValues: { [column]: originalValue },
            newValues: { [column]: value },
          });

          bulkOps.push({
            updateOne: {
              filter: { _id: new ObjectId(_id) },
              // a new column, or a value that changes, is a modification
              update: hasChange(original, { [column]: value })
                ? auditedUpdate({ [column]: value }, now)
                : { $set: { [column]: value } },
            },
          });

          // Fire Google Sheet log without awaiting — never blocks the response
          if (String(originalValue) !== String(value)) {
            logPromises.push(
              logToGoogleSheet({
                username: username || "System",
                brand,
                recordId: _id,
                columnName: column,
                oldValue: originalValue ?? "NULL",
                newValue: value,
                date: original?.Date,
                store: original?.StoreName,
              })
            );
          }
        }

        // ── STEP 3: Write everything in parallel ──────────────────────────────
        const [bulkResult] = await Promise.all([
          // Single bulkWrite replaces N sequential updateOne calls
          bulkOps.length > 0
            ? brandsDb.collection(brand).bulkWrite(bulkOps, { ordered: false })
            : Promise.resolve({ modifiedCount: 0 }),
          // Transaction log insert
          db.collection("TransactionLog").insertOne({
            transactionId,
            brand,
            operation: "calculated-column",
            status: "active",
            updates: transactionLogUpdates,
            column,
            isNewColumn,
            createdAt: new Date(),
          }),
        ]);

        // Google Sheet logs run in background — don't block the response
        Promise.allSettled(logPromises).catch(console.error);

        res.status(200).send({
          message: `Column '${column}' updated for ${bulkResult.modifiedCount} records`,
          transactionId,
          modifiedCount: bulkResult.modifiedCount,
        });
      } catch (err) {
        console.error("Error processing calculated column:", err);
        res.status(500).send({ message: "Error processing calculated column", error: err.message });
      }
    });

    app.post("/api/undo", async (req, res) => {
      try {
        const { brand, username } = req.body;
        if (!brand) return res.status(400).send({ message: "Brand is required" });

        const transaction = await db
          .collection("TransactionLog")
          .findOne({ brand, status: "active" }, { sort: { createdAt: -1 } });

        if (!transaction) return res.status(404).send({ message: "No actions to undo" });

        // ── Batch-read current states in ONE query ────────────────────────────
        const ids = transaction.updates.map((u) => new ObjectId(u.id));
        const currentStates = await brandsDb
          .collection(brand)
          .find({ _id: { $in: ids } })
          .toArray();
        const currentMap = new Map(currentStates.map((s) => [s._id.toString(), s]));

        const bulkOps = [];
        const logPromises = [];

        const now = new Date();
        for (const { id, originalValues } of transaction.updates) {
          const currentState = currentMap.get(id);
          if (currentState) {
            for (const key in originalValues) {
              const oldValue = currentState[key];
              const newValue = originalValues[key];
              if (String(oldValue) !== String(newValue)) {
                logPromises.push(
                  logToGoogleSheet({
                    username: username || "System (Undo)",
                    brand,
                    recordId: id,
                    columnName: key + " (UNDO)",
                    oldValue: oldValue ?? "NULL",
                    newValue: newValue ?? "NULL",
                    date: currentState.Date,
                    store: currentState.StoreName,
                  })
                );
              }
            }
          }
          const restore = withoutAudit(originalValues);
          delete restore._id;
          bulkOps.push({
            updateOne: {
              filter: { _id: new ObjectId(id) },
              update: currentState && hasChange(currentState, restore)
                ? auditedUpdate(restore, now)
                : { $set: restore },
            },
          });
        }

        const [result] = await Promise.all([
          brandsDb.collection(brand).bulkWrite(bulkOps, { ordered: false }),
          db.collection("TransactionLog").updateOne(
            { transactionId: transaction.transactionId },
            { $set: { status: "undone" } }
          ),
        ]);

        Promise.allSettled(logPromises).catch(console.error);

        res.send({ message: "Undo completed and logged", modifiedCount: result.modifiedCount });
      } catch (err) {
        console.error("Undo error:", err);
        res.status(500).send({ message: "Error performing undo", error: err.message });
      }
    });

    app.post("/api/redo", async (req, res) => {
      try {
        const { brand, username } = req.body;
        if (!brand) return res.status(400).send({ message: "Brand is required" });

        const transaction = await db
          .collection("TransactionLog")
          .findOne({ brand, status: "undone" }, { sort: { createdAt: -1 } });

        if (!transaction) return res.status(404).send({ message: "No actions to redo" });

        // ── Batch-read current states in ONE query ────────────────────────────
        const ids = transaction.updates.map((u) => new ObjectId(u.id));
        const currentStates = await brandsDb
          .collection(brand)
          .find({ _id: { $in: ids } })
          .toArray();
        const currentMap = new Map(currentStates.map((s) => [s._id.toString(), s]));

        const bulkOps = [];
        const logPromises = [];

        const now = new Date();
        for (const { id, newValues } of transaction.updates) {
          const currentState = currentMap.get(id);
          if (currentState) {
            for (const key in newValues) {
              const oldValue = currentState[key];
              const newValue = newValues[key];
              if (String(oldValue) !== String(newValue)) {
                logPromises.push(
                  logToGoogleSheet({
                    username: username || "System (Redo)",
                    brand,
                    recordId: id,
                    columnName: key + " (REDO)",
                    oldValue: oldValue ?? "NULL",
                    newValue: newValue ?? "NULL",
                    date: currentState.Date,
                    store: currentState.StoreName,
                  })
                );
              }
            }
          }
          const restore = withoutAudit(newValues);
          delete restore._id;
          bulkOps.push({
            updateOne: {
              filter: { _id: new ObjectId(id) },
              update: currentState && hasChange(currentState, restore)
                ? auditedUpdate(restore, now)
                : { $set: restore },
            },
          });
        }

        const [result] = await Promise.all([
          brandsDb.collection(brand).bulkWrite(bulkOps, { ordered: false }),
          db.collection("TransactionLog").updateOne(
            { transactionId: transaction.transactionId },
            { $set: { status: "active" } }
          ),
        ]);

        Promise.allSettled(logPromises).catch(console.error);

        res.send({ message: "Redo completed and logged", modifiedCount: result.modifiedCount });
      } catch (err) {
        console.error("Redo error:", err);
        res.status(500).send({ message: "Error performing redo", error: err.message });
      }
    });

    app.post("/api/check-transactions", async (req, res) => {
      try {
        const { brand } = req.body;
        const canUndo = await db
          .collection("TransactionLog")
          .findOne({ brand, status: "active" }, { sort: { createdAt: -1 } });
        const canRedo = await db
          .collection("TransactionLog")
          .findOne({ brand, status: "undone" }, { sort: { createdAt: -1 } });
        res.send({ canUndo: !!canUndo, canRedo: !!canRedo });
      } catch (err) {
        res.status(500).send({ message: "Error checking transactions" });
      }
    });

    app.post(
      "/api/bank-mapping-upload",
      upload.single("file"),
      async (req, res) => {
        try {
          if (!req.file)
            return res.status(400).send({ message: "No file uploaded" });
          const filePath = req.file.path;
          const fileExtension = req.file.originalname
            .split(".")
            .pop()
            .toLowerCase();
          let data = [];
          let headers = [];

          if (fileExtension === "csv") {
            await new Promise((resolve, reject) => {
              const results = [];
              fs.createReadStream(filePath)
                .pipe(csv())
                .on("headers", (h) => {
                  headers = h.map((header) =>
                    header.trim().replace(/\s+/g, "").replace(/\./g, "_"),
                  );
                })
                .on("data", (row) => results.push(cleanObjectForBMData(row)))
                .on("end", resolve)
                .on("error", reject);
              data = results;
            });
          } else {
            const workbook = XLSX.readFile(filePath);
            const sheet = workbook.Sheets[workbook.SheetNames[0]];
            const rawData = XLSX.utils.sheet_to_json(sheet, { header: 1 });
            headers = rawData[0].map((h) =>
              h
                ? h.toString().trim().replace(/\s+/g, "").replace(/\./g, "_")
                : "",
            );
            data = rawData.slice(1).map((row) => {
              const rowData = {};
              headers.forEach(
                (h, i) => (rowData[h] = row[i] !== undefined ? row[i] : null),
              );
              return cleanObjectForBMData(rowData);
            });
          }
          const result = await db.collection("BMData").insertMany(data);
          await db
            .collection("BMDataHeaders")
            .updateOne(
              { _id: "headerOrder" },
              { $set: { headers } },
              { upsert: true },
            );
          await fs.promises.unlink(filePath);
          res.send({
            message: "Bank mapping data uploaded",
            insertedCount: result.insertedCount,
          });
        } catch (err) {
          res.status(500).send({ message: "Error uploading bank mapping" });
        }
      },
    );

    app.post("/api/bank-mapping-data", async (req, res) => {
      try {
        const { state = [], posName = [], brand = [] } = req.body || {};
        let data = await db
          .collection("BMData")
          .aggregate([
            {
              $match: {
                ...(state.length > 0 && { State: { $in: state } }),
                ...(posName.length > 0 && { Name: { $in: posName } }),
                ...(brand.length > 0 && { Brand: { $in: brand } }),
              },
            },
          ])
          .toArray();
        if (data.length === 0) return res.send([]);
        const headerDoc = await db
          .collection("BMDataHeaders")
          .findOne({ _id: "headerOrder" });
        const headers = headerDoc ? headerDoc.headers : [];
        const allColumns =
          headers.length > 0
            ? headers
            : Object.keys(data[0]).filter((col) => col !== "_id");
        res.send(
          data.map((record) => {
            const normalized = { _id: record._id.toString() };
            allColumns.forEach(
              (col) =>
                (normalized[col] =
                  record[col] !== undefined ? record[col] : null),
            );
            return normalized;
          }),
        );
      } catch (err) {
        res.status(500).send({ message: "Error fetching mapping data" });
      }
    });

    app.post("/api/bank-mapping-delete", async (req, res) => {
      try {
        const { ids } = req.body;
        const result = await db
          .collection("BMData")
          .deleteMany({ _id: { $in: ids.map((id) => new ObjectId(id)) } });
        res.send({
          message: "Deleted successfully",
          deletedCount: result.deletedCount,
        });
      } catch (err) {
        res.status(500).send({ message: "Error deleting data" });
      }
    });

    app.post(
      "/api/store-data-upload",
      upload.single("file"),
      async (req, res) => {
        try {
          if (!req.file)
            return res.status(400).send({ message: "No file uploaded" });
          const filePath = req.file.path;
          const fileExtension = req.file.originalname
            .split(".")
            .pop()
            .toLowerCase();
          let data = [];
          if (fileExtension === "csv") {
            await new Promise((resolve, reject) => {
              fs.createReadStream(filePath)
                .pipe(csv())
                .on("data", (row) => data.push(cleanObjectForBMData(row)))
                .on("end", resolve)
                .on("error", reject);
            });
          } else {
            const workbook = XLSX.readFile(filePath);
            data = XLSX.utils
              .sheet_to_json(workbook.Sheets[workbook.SheetNames[0]])
              .map(cleanObjectForBMData);
          }
          const result = await db.collection("StoreData").insertMany(data);
          await fs.promises.unlink(filePath);
          res.send({
            message: "Store data uploaded",
            insertedCount: result.insertedCount,
          });
        } catch (err) {
          res.status(500).send({ message: "Error uploading store data" });
        }
      },
    );

    app.post("/api/store-data", async (req, res) => {
      try {
        const data = await db.collection("StoreData").find({}).toArray();
        if (data.length === 0) return res.send({ storeData: [] });
        const allColumns = Array.from(
          new Set(data.flatMap((record) => Object.keys(record))),
        ).filter((col) => col !== "_id");
        res.send({
          storeData: data.map((record) => {
            const normalized = { _id: record._id.toString() };
            allColumns.forEach(
              (col) =>
                (normalized[col] =
                  record[col] !== undefined ? record[col] : null),
            );
            return normalized;
          }),
        });
      } catch (err) {
        res.status(500).send({ message: "Error fetching store data" });
      }
    });

    app.post("/api/store-data-delete", async (req, res) => {
      try {
        const result = await db.collection("StoreData").deleteMany({
          _id: { $in: req.body.ids.map((id) => new ObjectId(id)) },
        });
        res.send({
          message: "Deleted successfully",
          deletedCount: result.deletedCount,
        });
      } catch (err) {
        res.status(500).send({ message: "Error deleting" });
      }
    });

    app.post("/api/store-data-add", async (req, res) => {
      try {
        const result = await db
          .collection("StoreData")
          .insertOne(cleanObjectForBMData(req.body.data));
        res.send({
          message: "Added successfully",
          insertedId: result.insertedId,
        });
      } catch (err) {
        res.status(500).send({ message: "Error adding" });
      }
    });

    app.post("/api/store-data-update", async (req, res) => {
      try {
        const result = await db
          .collection("StoreData")
          .updateOne(
            { _id: new ObjectId(req.body.id) },
            { $set: cleanObjectForBMData(req.body.updates) },
          );
        res.send({ message: "Updated successfully" });
      } catch (err) {
        res.status(500).send({ message: "Error updating" });
      }
    });

    app.post("/api/bank-mapping-add", async (req, res) => {
      try {
        const result = await db
          .collection("BMData")
          .insertOne(cleanObjectForBMData(req.body.data));
        res.send({
          message: "Added successfully",
          insertedId: result.insertedId,
        });
      } catch (err) {
        res.status(500).send({ message: "Error adding bank mapping" });
      }
    });

    app.post("/api/bank-mapping-update", async (req, res) => {
      try {
        const result = await db
          .collection("BMData")
          .updateOne(
            { _id: new ObjectId(req.body.id) },
            { $set: cleanObjectForBMData(req.body.updates) },
          );
        res.send({ message: "Updated successfully" });
      } catch (err) {
        res.status(500).send({ message: "Error updating bank mapping" });
      }
    });

    app.get("/api/bofa-accounts", async (req, res) => {
      try {
        if (!mongoClient) await connectToMongoDB();
        const transactionsDb = mongoClient.db("Transactions");
        const metadataDb = mongoClient.db("transactionsDB");
        let accounts = await transactionsDb
          .collection("bofa_transactions")
          .aggregate([
            {
              $group: {
                _id: "$accountNumber",
                accountName: { $first: "$accountName" },
              },
            },
            { $project: { _id: 0, accountNumber: "$_id", accountName: 1 } },
          ])
          .toArray();
        const mappings = await metadataDb
          .collection("BMData")
          .find({})
          .project({
            BankAccountNo1: 1,
            BankAccountNo2: 1,
            BankAccountNo3: 1,
            BankAccountNo4: 1,
            CompanyTaxName: 1,
          })
          .toArray();
        accounts = accounts.map((acc) => {
          if (acc.accountName) return acc;
          const found = mappings.find((m) =>
            [
              m.BankAccountNo1,
              m.BankAccountNo2,
              m.BankAccountNo3,
              m.BankAccountNo4,
            ].some((bn) => String(bn).includes(String(acc.accountNumber))),
          );
          return {
            accountNumber: acc.accountNumber,
            accountName: found ? found.CompanyTaxName : "Unknown Entity",
          };
        });
        res.send(
          accounts.sort((a, b) =>
            (a.accountName || "").localeCompare(b.accountName || ""),
          ),
        );
      } catch (err) {
        res.status(500).send({ message: "Error fetching accounts" });
      }
    });

    app.post("/api/bofa-data", async (req, res) => {
      try {
        if (!mongoClient) await connectToMongoDB();
        const transactionsDb = mongoClient.db("Transactions");
        const { accountNumbers, startDate, endDate } = req.body;
        const data = await transactionsDb
          .collection("bofa_transactions")
          .find({
            accountNumber: { $in: accountNumbers },
            asOfDate: { $gte: startDate, $lte: endDate },
          })
          .sort({ accountNumber: 1, asOfDate: 1 })
          .toArray();
        res.send(data);
      } catch (err) {
        res.status(500).send({ message: "Error fetching bofa data" });
      }
    });

    app.get("/api/due-to-due-mappings", async (req, res) => {
      try {
        const metadataDb = mongoClient.db("transactionsDB");
        const data = await metadataDb.collection("DueToDueCompanies").find({}).toArray();
        res.send(data);
      } catch (err) {
        res.status(500).send({ message: "Error fetching mappings", error: err.message });
      }
    });

    app.post("/api/due-to-due-mappings", async (req, res) => {
      try {
        const metadataDb = mongoClient.db("transactionsDB");
        const { canonical, variant, addedBy } = req.body;
        const newMapping = {
          canonical,
          variant,
          addedBy: addedBy || "Admin",
          addedAt: new Date()
        };
        const result = await metadataDb.collection("DueToDueCompanies").insertOne(newMapping);
        res.send({ message: "Added successfully", insertedId: result.insertedId });
      } catch (err) {
        res.status(500).send({ message: "Error adding mapping", error: err.message });
      }
    });

    app.put("/api/due-to-due-mappings/:id", async (req, res) => {
      try {
        const metadataDb = mongoClient.db("transactionsDB");
        const { canonical, variant, addedBy } = req.body;
        const result = await metadataDb.collection("DueToDueCompanies").updateOne(
          { _id: new ObjectId(req.params.id) },
          { $set: { canonical, variant, addedBy: addedBy || "Admin", addedAt: new Date() } }
        );
        res.send({ message: "Updated successfully" });
      } catch (err) {
        res.status(500).send({ message: "Error updating mapping", error: err.message });
      }
    });

    app.delete("/api/due-to-due-mappings/:id", async (req, res) => {
      try {
        const metadataDb = mongoClient.db("transactionsDB");
        const result = await metadataDb.collection("DueToDueCompanies").deleteOne({ _id: new ObjectId(req.params.id) });
        res.send({ message: "Deleted successfully", deletedCount: result.deletedCount });
      } catch (err) {
        res.status(500).send({ message: "Error deleting mapping", error: err.message });
      }
    });

    // JSON errors (with CORS headers) instead of HTML pages the browser reports as CORS failures
    app.use((err, req, res, next) => {
      if (res.headersSent) return next(err);
      console.error("Request error:", err.message);
      const status =
        err.status ||
        err.statusCode ||
        (err.code === "LIMIT_FILE_SIZE" ? 413 : 500);
      res.status(status).send({ message: err.message || "Server error" });
    });

    const server = app.listen(port, () => {});
    // Longer than nginx's upstream keep-alive, otherwise nginx reuses a
    // connection Node just closed and returns a random 502.
    server.keepAliveTimeout = 65000;
    server.headersTimeout = 66000;
    server.requestTimeout = 0;
}

process.on("SIGINT", async () => {
  if (mongoClient) await mongoClient.close();
  process.exit(0);
});
