var sys = require('util');
var stomp = require('stomp');
var cluster = require('cluster');
var request = require('request');
var bunyan = require('bunyan');

if (cluster.isMaster) {
    let numClusters = (require('os').cpus().length * 1.4).toFixed();//e.g 24 Cores will run 33

    console.log(`Master ${process.pid} is setting up ${numClusters} workers...`);
    // Fork workers.
    for (let i = 0; i < numClusters; i++) {
        cluster.fork();
    }
    cluster.on('online', function (worker) {
        console.log(`Worker ${worker.process.pid} is online.`);
    });
    cluster.on('exit', (worker, code, signal) => {
        console.log('Worker ' + worker.process.pid + ' died with code: ' + code + ', and signal: ' + signal);
        cluster.fork(); // Create a New Worker, If Worker is Dead
    });
} else {
    var logger = bunyan.createLogger({
        name: 'rating-engine',
        streams: [
            {
                level: 'info',
                type: 'rotating-file',
                period: '1d',
                count: 90,
                path: `/var/log/rating/rating_engine_worker_${cluster.worker.id}.log`  // log ERROR and above to a file
            },
            {
                level: 'error',
                type: 'rotating-file',
                period: '1d',
                count: 90,
                path: `/var/log/rating/rating_engine_error_worker_${cluster.worker.id}.log`  // log ERROR and above to a file
            }
        ]
    });

    var staging = {
        /*	'923004192621': {
                MSISDN: '923004192621',
                url: 'http://10.200.90.34/diameter_api2.php'
            },
        */    '923014727624': {
            MSISDN: '923014727624',
            //   url: 'http://m2m.ismart.link/diameter_api_jmcp.php'
            url: 'http://10.200.90.39/diameter_api.php'
        },
    };

    var billingUrl = "http://10.200.90.39/diameter_api.php";
    //var jmcpUrl = "http://jmcp.raabta360.com/diameter_api_jmcp.php";
    var jmcpUrl = "http://10.226.122.15/diameter_api_jmcp.php";

// Set debug to true for more verbose output.
// login and passcode are optional (required by rabbitMQ)
    var stomp_args = {
        port: 61613,
        host: 'localhost',
        debug: false,
        login: '',
        passcode: '',
    };

    var consumer = new stomp.Stomp(stomp_args);

    var poolDataApns = ["proactivepakistan", "jazzbusinessdata", "fbr", "service", "uet", "mipak", "silk", "PremierFormica", "silkbank", "PTTADT", "microtrack", "ubank", "ntcntdc", "abslabs1", "a2zepay", "mtpl", "ecofin", "abslabs2", "Gilgit", "AMTELECOM", "amtelecom", "amt", "AMT", "Jazzbusinessdata", "APNTRAKKER", "TECHNERD", "technerd", "SHANFOODS", "shanfoods", "shanfoods1", "MULPHILOG", "Mulphilog"]

    var producerQueue = 'DIAMETER_RATING_RESPONSES_QUEUE';

// 'activemq.prefetchSize' is optional.
// Specified number will 'fetch' that many messages
// and dump it to the consumer.
    var headers = {
        destination: '/queue/DIAMETER_RATING_REQUESTS_QUEUE',
        ack: 'consumer',
//    'activemq.prefetchSize': '10'
    };

    var messages = 0;

    consumer.connect();

    function message_callback(body, headers) {
    }

    consumer.on('connected', function () {
        consumer.subscribe(headers, message_callback);
        logger.info('Connected to ActiveMQ');
    });

    consumer.on('message', function (message) {
        logger.info("New Message: " + message.body.toString());
        // myUrl = billingUrl;
        myUrl = jmcpUrl;
        var diameterReq = JSON.parse(message.body.toString());
        if (diameterReq.RequestState == 'CONTINUE' || diameterReq.RequestState == 'START') {
            logger.info("Update: " + diameterReq.RequestId + " -> " + diameterReq.MSISDN);
        }
        // if(diameterReq.CalledStationId == "proactivepakistan") {
        if (poolDataApns.indexOf(diameterReq.CalledStationId) != -1) {
            myUrl = billingUrl;
        }

        if (diameterReq.MSISDN in staging) {
            myUrl = staging[diameterReq.MSISDN].url;
            logger.info("Test MSISDN: " + diameterReq.MSISDN + ", URL: " + myUrl);
        }

        logger.info("Apn: " + diameterReq.CalledStationId + ", SessionID: " + diameterReq.RequestId + ", URL: " + myUrl);

        request.post({
            url: myUrl,
            form: {request_data: message.body.toString()},
            timeout: 30000,
        }, function (error, resp, body) {
            //console.log(this);
            if (error != null) {
                logger.error("API Error: " + error);
            }
            apiResponse = "";
            try {
                logger.info(`API Response: ${this.requestState} : ${body}`);
                apiResponse = JSON.parse(body);
            } catch (err) {
                logger.error("Error parsing JSON: " + err);
                if (this.requestState == "START") {
                    apiResponse = {
                        RequestId: this.requestId,
                        Allow: true
                    };
                } else if (this.requestState == "CONTINUE") {
                    apiResponse = {
                        RequestId: this.requestId,
                        Allow: true,
                        MultipleServicesCreditControlAnswer: [
                            {
                                GrantedServiceUnit: {
                                    InputOctet: 13107200,
                                    OutputOctet: 13107200,
                                    TotalOctet: 1048576,
                                    ServiceSpecificUnits: 77,
                                    Time: 3600
                                },
                                ValidityTime: 3600,
                                RatingGroup: 11,
                                ServiceIdentifier: 11,
                                Allow: true
                            }
                        ]
                    }
                } else if (this.requestState == "END") {
                    //DO NOTHING IN CASE OF END
                }
                //AS in case of END it will be empty
                if (apiResponse != "") {
                    body = JSON.stringify(apiResponse);
                    logger.info(`Error Debug: ${this.requestState} : ${body}`);
                    consumer.send({
                        'destination': producerQueue,
                        'body': body
                    }, true);
                }
                return;//Below Linese will not execute
            }//End Catch

            //Don't Send response in case of END request
            if (this.requestState != "END") {
                logger.info(`Debug: ${this.requestState} : ${body}`);
                consumer.send({
                    'destination': producerQueue,
                    'body': body
                }, true);
            }
        }.bind({
            requestId: diameterReq.RequestId,
            requestState: diameterReq.RequestState
        }));

        messages++;
    });

    consumer.on('receipt', function (receipt) {
        logger.info("RECEIPT: " + receipt);
    });

    consumer.on('error', function (error_frame) {
        logger.error(error_frame.body);
        consumer.disconnect();
    });
}
