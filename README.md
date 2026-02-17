# ScenGen

**Author**: Anvith Vobbilisetty  
**Email**: anvith.vobbilisetty@hpe.com  
**Date**: 11/27/24  

## PLEASE READ

### Description
This scenario generation toolkit serves to streamline the showcase of OpsRamp alert management capabilities. The program creates a demonstration environment and uses OpsRamps' API to create different real-world alert streams. It is packaged with an API that allows the user to interact with the generators during runtime.

Components:

Environment Manager:
Supports creation and deletion of numerous dummy environments each consisting of simuated realistic resources. Comes with all of OpsRamp's monitoring packages.


Alert Stream Manager:
Sends custom alert streams to the resources in any dummy environment. Features include pausing, resuming, and activating multiple alert streams per environment.

Regime Manager:







### Initial Set Up
- Install Docker if not currently present on your system.
- Clone this repository.
- **UPDATE `credentials.yaml` with credentials and information (IMPORTANT)**:
   - `Client_creation`, `creation_secret` - These must be credentials for a user with PARTNER level permissions over the pod.
   - `email`, `email2` - These are mandatory only for generator 4 & generator 5. You can put the same email for both if needed.
   - `env_name` - The name of the dummy environment/client the alerts will be sent to.
   - `management_profile` - Can be any name, up to you, necessary for creating resources.
   - `PartnerID` - Partner UUID, found in OpsRamp UI.
   - `pod_id` - e.g., api-2adc3.opsramp.com, pod URL that you have access to.
   - `unique_id` - LEAVE BLANK.
- In the terminal, CD to the cloned repository:
  - Run `docker-compose build` - this will build the container.
  - Run `docker-compose up` - this will start the container.
- Now using a separate terminal, you can send commands to the API that controls the generators as they are now initialized and listening.

### Basic Instructions
1. Start any one of the generators by using their endpoint. If you want to start generator 1, simply type in the command line `curl -X POST "http://localhost:8000/generator1"`. The controller API is mapped to port 8000, all commands must be sent through here. Do not run any two generators at the same time.
2. If you want to use a different generator, make sure to terminate the current generator before you do so. If you wish to reset the alert browser for the next generator, use the reset endpoint for that generator. All capabilities and instructions to use them are listed in the endpoints section, make sure to read them to avoid complications.
3. Once started, navigate to your pod and go to the alert browser. Create a view with the name of the client you specified in the credentials file. Watch as realistic alerts stream in.

### Endpoints

#### Step
Step through the generator `/step(x)`: E.G. If using generator 4, simply do `"curl -X POST "http://localhost:8000/step4"` in a separate command line. 

`/step` - This allows you to step through the generator. It also serves as a pause for the generator. While in step mode, to go to the next action use `/continue`. To toggle out of step mode, simply do `/step` again and then `/continue`, and the generator will resume. Remember to specify what generator when using these commands, if using generator 4, then it would be `/step4`, `/continue4`. This goes for every command.

#### Terminate
Terminate and reinitialize the current generator that is running. This stops all processes and reboots the generator. `"curl -X POST "http://localhost:8000/terminate3"` to terminate and reinitialize generator three if needed. It will need to be started manually again, e.g. do `"curl -X POST "http://localhost:8000/generator3"` if you want to use it again.

#### Delete
Deletes the client and resets the `unique_id`. Use for when you are done with the generator before termination to delete the dummy environment. `"curl -X POST "http://localhost:8000/delete3"` if generator 3 is currently active.

This deletes the dummy client environment entirely. Make sure to run this command before you terminate the specific generator that you are using.

#### Continue
Continues to the next step when in step mode. Can only be used when step mode is enabled

For example, `"curl -X POST "http://localhost:8000/continue3"` if you are currently using generator 3.

#### Reset
Reset the alert browser by healing all currently critical alerts. This is strongly recommended if you plan on using a different generator afterwards.
If using generator 3, do `curl -X POST "http://localhost:8000/reset3"`.

`/reset` - Only after a generator has finished a cycle, run this command to heal all currently critical alerts. If you do not want to use the currently active generator, you must terminate and reinitialize it by using the `/terminate` endpoint for that generator. e.g., `/terminate5` to terminate & reinitialize generator 5.



### Use Cases and Generator Rundown

#### Generator 1 (AlertHeal.py)
**View Open Critical Alerts**  
User wants to see open critical alerts on resources tagged production in an environment where the following is a constant occurrence:
- 10 critical alerts arrive every 2 minutes on a random production resource.
- 5 open critical alerts get auto-healed every 2 minutes.
- Intermittent warning alerts are posted to simulate a real environment.

#### Generator 2 (AlertAcknowledge.py)
**View Acknowledged Alerts**  
User wants to see acknowledges critical alerts:
- 10 critical alerts arrive every 2 minutes on a random production resource.
- 5 open critical alerts get auto-healed every 2 minutes.
- 5 open critical alerts get acknowledged by a user every 10 minutes.
- Intermittent warning alerts are posted to simulate a real environment.

#### Generator 3 (AlertIncident.py)
**View Incidented Alerts**  
User wants to see alerts for which an incident has been created:
- 10 critical alerts arrive every 2 minutes on a random production resource.
- 5 open critical alerts get auto-healed every 2 minutes.
- 5 open critical alerts get acknowledged by a user every 10 minutes.
- Incidents are created by a user for 3 acknowledged alerts every 10 minutes.

#### Generator 4 (NotifyEscalation.py)
**Escalate Alerts That Impact Servers Running Business Critical Workloads**  
A customer is managing 5 AWS EC2 instances in their operational environment:
- Some instances run business-critical workloads, and others run non-business critical workloads.
- The customer has tagged instances running business-critical workloads with the tag “business-critical”.
- The customer wants staff on duty to be notified of alerts on tagged instances if it remains unacknowledged for > 5 minutes.
- The customer has different staff on duty, depending on the time of week:
  - Alice is on duty to handle alerts during normal business hours: Monday to Friday, 8:00 AM – 6:00 PM.
  - John is on duty to handle alerts during any non-business hour of the week.

#### Generator 5 (IncidentEscalation.py)
**Create and Close Incidents in an ITSM System**  
A customer manages all IT issues centrally via a service desk team:
- The service desk team uses an ITSM system.
- The customer wants all alerts that remain open for > 5 minutes to be registered as an incident in the ITSM system.
- If an alert self-resolves after 5 minutes, the customer wants the corresponding incident to be auto-closed in the ITSM system.


### Use Cases:


**View open critical alerts(Generator1)**

 

Customers managing large infrastructure may need to deal with high volume of incoming alerts. The size of the NOC team dealing with these alerts is limited. In such cases, customers would want the NOC team to be able to spend their time in an optimal fashion by only looking at critical alerts that may demand their attention. OpsRamp’s alert filters allow you to select a view/filter so you can see critical alerts from only the resources you are interested in. In this generator we simulate an environment where we have 10 critical alerts that are generated every 2 mins on a set of production resources. Any 5 of them get healed in the same 2 mins. 

 

 

**View acknowledged alerts(Generator 2)**

Customers managing large infrastructure may need to deal with high volume of incoming alerts. A NOC user typically acknowledges an alert to let other members in the NOC know that someone has looked at the alert or that someone is working on remediating the alert. Customers may want to know how many alerts are being actively pursued by the NOC team at any instant. OpsRamp’s alert filters allow you to configure a view/filter to get a picture of the number of acknowledged alerts. In this generator  we simulate an environment where we have 10 critical alerts that are generated every 2 mins on a set of production resources. Any 5 of them get healed in the same 2 mins and about 5 open critical alerts acknowledged by a users every 10 mins.

 

**View incidented alerts(Generator 3)**

Customers managing large infrastructure may need to deal with high volume of incoming alerts. An incident is typically created when an alert requires deeper investigation or some action to remediate it. Customers may want to know how many incidents are being actively worked on by the NOC team at any instant. OpsRamp’s alert filters allow you to configure a view/filter to get a picture of the number of acknowledged alerts. In this generator we simulate an environment where we have 10 critical alerts that are generated every 2 mins on a set of production resources. Any 5 of them get healed in the same 2 mins and about 5 open critical alerts acknowledged by a users every 10 mins; and an incident are created for every 3 acknowledged alerts every 10 mins. The alert view allows a user to view all the ticketed alerts on the resources that are tagged as production.





