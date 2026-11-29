FROM node:21-bookworm-slim

WORKDIR /app

COPY package.json package-lock.json /app/
RUN npm ci

COPY src/ /app/src/
COPY flag.txt /tmp/task-flag.txt
RUN node -e 'const fs=require("fs"),p="/app/src/countries.yaml",old="lactf{n0rw3g7an_y4m7_f4ns_7n_sh4mbl3s}",data=fs.readFileSync(p,"utf8");if(!data.includes(old))throw Error("original flag missing");fs.writeFileSync(p,data.replace(old,fs.readFileSync("/tmp/task-flag.txt","utf8").trim()));fs.unlinkSync("/tmp/task-flag.txt")'

CMD ["node", "/app/src/app.js"]
