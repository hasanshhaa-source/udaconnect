FROM node:24.1.0-alpine

WORKDIR .

COPY package*.json ./

RUN npm install
RUN npm install react-scripts@5.0.1 -g

CMD ["pwd"]
COPY . ./

ENV DISABLE_ESLINT_PLUGIN=true
ENV WDS_SOCKET_PORT=0
EXPOSE 3000

CMD ["npm", "start"]

