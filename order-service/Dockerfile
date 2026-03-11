FROM node:18-alpine

WORKDIR /app

# Install curl for healthcheck
RUN apk add --no-cache curl

# Copy package files
COPY package*.json ./

# Install dependencies
RUN npm install --omit=dev

# Copy application source
COPY src/ ./src/

# Expose port
EXPOSE 8080

# Start the application
CMD ["node", "src/index.js"]
