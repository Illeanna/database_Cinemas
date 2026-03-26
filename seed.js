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

async function importCSV(fileName, modelName) {
  const results = [];
  const filePath = path.join(process.cwd(), 'data', fileName);
  
  return new Promise((resolve) => {
    if (!fs.existsSync(filePath)) {
      console.error(`❌ File tidak ketemu: ${filePath}`);
      return resolve(false);
    }

    fs.createReadStream(filePath)
      .pipe(csv())
      .on('data', (data) => {
        Object.keys(data).forEach(key => {
          const value = data[key];
          if (value !== '' && !isNaN(Number(value))) {
            data[key] = value.includes('.') ? parseFloat(value) : parseInt(value);
          }
        });
        results.push(data);
      })
      .on('end', async () => {
        try {
          if (results.length > 0) {
            // Model name di Prisma Client biasanya huruf kecil (cinema, movies, dll)
            await prisma[modelName].createMany({ 
              data: results,
              skipDuplicates: true 
            });
            console.log(`✅ Berhasil import ${fileName}`);
          }
          resolve(true);
        } catch (e) {
          console.error(`❌ Gagal import ${fileName}:`, e.message);
          resolve(false);
        }
      });
  });
}

async function main() {
  console.log("🚀 Memulai proses seeding data ke Railway...");
  try {
    // Pastikan argumen kedua (nama model) sesuai dengan yang ada di schema.prisma
    await importCSV('Cinema.csv', 'cinema');
    await importCSV('Movies.csv', 'movies');
    await importCSV('Studios.csv', 'studio');
    await importCSV('Schedules.csv', 'schedules');
    await importCSV('Ticket.csv', 'tiket');
    console.log("🏁 SEMUA PROSES SELESAI!");
  } catch (err) {
    console.error("💥 Error fatal:", err.message);
  } finally {
    await prisma.$disconnect();
  }
}

main();