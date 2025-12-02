const fs = require('fs');
const path = require('path');

// Helper function to convert UTC date to US/Eastern timezone
function convertToEastern(utcDateString) {
    const utcDate = new Date(utcDateString);
    
    // Format date components in US/Eastern timezone
    const formatter = new Intl.DateTimeFormat('en-US', {
        timeZone: 'America/New_York',
        year: 'numeric',
        month: '2-digit',
        day: '2-digit',
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
        fractionalSecondDigits: 3,
        hour12: false
    });
    
    const parts = formatter.formatToParts(utcDate);
    const year = parts.find(p => p.type === 'year').value;
    const month = parts.find(p => p.type === 'month').value;
    const day = parts.find(p => p.type === 'day').value;
    const hour = parts.find(p => p.type === 'hour').value;
    const minute = parts.find(p => p.type === 'minute').value;
    const second = parts.find(p => p.type === 'second').value;
    const fractionalSecond = parts.find(p => p.type === 'fractionalSecond')?.value || '000';
    
    // Calculate timezone offset for US/Eastern (handles EST/EDT automatically)
    // The offset is negative because Eastern is behind UTC
    // Create a date string treating Eastern time as if it were UTC, then compare
    const easternAsUTC = new Date(`${year}-${month}-${day}T${hour}:${minute}:${second}.${fractionalSecond}Z`);
    const offsetMs = easternAsUTC.getTime() - utcDate.getTime();
    const offsetHours = Math.round(offsetMs / 3600000);
    // Eastern is behind UTC, so offset should be negative (e.g., -05:00 for EST, -04:00 for EDT)
    const offsetSign = offsetHours < 0 ? '-' : '+';
    const offsetStr = `${offsetSign}${String(Math.abs(offsetHours)).padStart(2, '0')}:00`;
    
    return `${year}-${month}-${day}T${hour}:${minute}:${second}.${fractionalSecond}${offsetStr}`;
}

// Path to your uploaded JSON file
const inputPath = 'data.json';   // Update if needed
const outputPath = 'output.csv';

// Read JSON file
const rawData = fs.readFileSync(inputPath, 'utf8');
const jsonData = JSON.parse(rawData);

// Extract required fields
const rows = jsonData.map(item => {
    const agentId = item.agentId || '';
    const phoneNumber =
        item.recipients && item.recipients.length > 0
            ? item.recipients[0].phoneNumber
            : '';
    
    // Convert UTC to US/Eastern timezone
    const createdAt = item.createdAt ? convertToEastern(item.createdAt) : '';
    
    return { agentId, phoneNumber, createdAt };
});

// Convert to CSV
let csv = 'agentId,phoneNumber,createdAt\n';
rows.forEach(row => {
    csv += `"${row.agentId}","${row.phoneNumber}","${row.createdAt}"\n`;
});

// Save CSV file
fs.writeFileSync(outputPath, csv, 'utf8');

console.log('CSV created at:', outputPath);
