const express = require('express');
const {Kafka} = require('kafkajs');

const app = express();
app.use(express.json());

const kafka = new Kafka({
    clientId:'api',
    brokers:['localhost:9092','localhost:9093']
});

const producer = kafka.producer();

async function Init()
{
    await producer.connect();
    console.log('Producer connected');
}


Init();

app.post('/order',async (req,res) => {
    try 
    {
        const {userId,order} = req.body;
        await producer.send({
            topic:'orders',
            messages:[
                {
                    key:String(userId),
                    value:JSON.stringify(order)
                }
            ]
        });
        res.status(201).send('order produced successfully');
    }
    catch(err)
    {
        console.error('err producing message',err);
        res.status(500).send('err producing message');
    }
});



app.listen(3000,() => {
    console.log('server is running on port 3000');
});