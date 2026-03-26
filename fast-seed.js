const { PrismaClient } = require('@prisma/client');
const fs = require('fs');
const path = require('path');
const csv = require('csv-parser');
require('dotenv').config();

const prisma = new PrismaClient({
  datasources: {
    db: {
      url: process.env.DATABASE_URL
    }
  }
});

async function runFastImport(fileName, modelName) {
  const filePath = path.join(process.cwd(), 'data', fileName);
  
  if (!fs.existsSync(filePath)) {
    console.error(`\n❌ File ${fileName} tidak ketemu!`);
    return;
  }

  console.log(`\n⏳ Memulai import ${fileName}...`);
  let count = 0;
  let batch = [];
  const BATCH_SIZE = 1000; 

  return new Promise((resolve, reject) => {
    // KITA PAKAI VARIABEL STREAM DI SINI
    const stream = fs.createReadStream(filePath).pipe(csv());

    stream.on('data', async (row) => {
      Object.keys(row).forEach(key => {
        const value = row[key];
        if (value !== '' && !isNaN(Number(value))) {
          row[key] = value.includes('.') ? parseFloat(value) : parseInt(value);
        }
      });
      
      batch.push(row);

      if (batch.length >= BATCH_SIZE) {
        stream.pause(); // 🛑 BERHENTI BACA CSV SEBENTAR
        const currentBatch = [...batch];
        batch = [];
        try {
          await prisma[modelName].createMany({ 
            data: currentBatch, 
            skipDuplicates: true 
          });
          count += currentBatch.length;
          process.stdout.write(`\r🚀 Progress ${modelName}: ${count} baris masuk...`);
          stream.resume(); // ▶️ LANJUT BACA CSV LAGI
        } catch (err) {
          console.error(`\n❌ Error di baris ${count}:`, err.message);
          stream.resume();
        }
      }
    })
    .on('end', async () => {
      if (batch.length > 0) {
        await prisma[modelName].createMany({ data: batch, skipDuplicates: true });
        count += batch.length;
      }
      console.log(`\n✅ SELESAI! ${fileName}: Total ${count} data.`);
      resolve();
    })
    .on('error', reject);
  });
}

async function main() {
  console.log("🎬 MEMULAI IMPORT JUTAAN DATA KE RAILWAY...");
  try {
    await runFastImport('Cinema.csv', 'cinema');
    await runFastImport('Movies.csv', 'movies');
    await runFastImport('Studios.csv', 'studio');
    await runFastImport('Schedules.csv', 'schedules');
    await runFastImport('Ticket.csv', 'tiket');
    console.log("\n🏁 SEMUA DATA BERHASIL MASUK KE RAILWAY!");
  } catch (e) {
    console.error("\n💥 Error fatal:", e.message);
  } finally {
    await prisma.$disconnect();
  }
}

main();