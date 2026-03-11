FROM node:18-alpine

WORKDIR /app

# Copy package files
COPY package*.json ./

# Install dependencies
RUN npm install --omit=dev

# Copy application source
COPY src/ ./src/

# Start the application
CMD ["node", "src/index.js"]
