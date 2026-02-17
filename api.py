import concurrent.futures
import uvicorn
from fastapi import FastAPI, HTTPException, Response
import os
from threading import Lock
import requests
import subprocess
import time
import threading
import yaml
import json
import subprocess
import requests
import re
import time
import sys
import threading
from pydantic import BaseModel
import random
from apscheduler.schedulers.background import BackgroundScheduler
import datetime
import threading
from typing import List, Dict
import uuid
import signal

active_regimes = {}
active_jobs = {}
job_pause_flags = {}
pattern_pairings = {}
escalation_information = {} #nested dictionary with information about each escalation
executor = concurrent.futures.ThreadPoolExecutor(max_workers=50)

paused_streams = {}








regime_pairings = {}
#put everything here manuallly
#NOW MUST create two things, one being ai alert streams trained on the the alerts dump, have to also email the alerts dump to myself
#also have to integrate perhaps a front end and chatbot system
app = FastAPI()


resourceids = {} #key is the name of the environment, value is the list of resource ids it has, just pick at random when using the alert stream
stop_flags = {} #can be updated to pause a specific stream
active_patterns = {} #key is the unique id, value is  list of currently active patterns in id form









# Simulated long-running task


@app.get("/scengen") #root
def root():
    return {"message": "Welcome to the generator API"}


global config, pod_id, creation_token, client_creation, creation_secret, partner_id, primary_email, secondary_email, management_profile, active_environments, resource_pairing
active_environments = {}
resource_pairing = {}

config_path = os.path.join(os.path.dirname(__file__), "credentials.yaml")


try:
    with open(config_path, "r") as file:
        config = yaml.safe_load(file)

        pod_id = config["pod_id"]
        client_creation = config["client_creation"]
        creation_secret = config["creation_secret"]
        partner_id = config["partner_id"]
        management_profile = config["management_profile"]
        primary_email = config["primary_email"]
        secondary_email = config["secondary_email"]
        


except FileNotFoundError:
    raise Exception(f"Could not find {config_path}, please ensure it exists and is accessible.")
except yaml.YAMLError as e:
    print(f"Error loading configuration file: {e}")
    sys.exit(1)
except Exception as e:
    print(f"An unexpected error occurred: {e}")
    sys.exit(1)

#now go through one by one and implement function, then at the end bug test
#also have to get alerts dump
#additionally have to get the appropriate create view function
#organize helpers by the purpose that they are being used for


#environment helpers(may need to create more for proper storage of variables)


#add assign tag value pair
def tagvaluepair(unique_id: str, token: str, pod_id: str):
    url = f"https://{pod_id}/api/v3/tenants/{unique_id}/tags"
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = [
        {
            "name": f"business-critical{random.randint(1,100)}"
        }
    ]
    tag_id = ""
    tag_response = requests.post(url, headers=headers, json=data)  # creates a tag called production1
    
    try:
        json_response = tag_response.json()
        if isinstance(json_response, list) and len(json_response) > 0:
            tag_id = json_response[0].get("id", "")
            if tag_id:
                print("Tag ID found:", tag_id)
            else:
                print("Tag ID not found in the JSON response.")
       
    except json.JSONDecodeError:
        print("Error decoding JSON response")
        print("Response text:", tag_response.text)
        tag_id = ""

    new_url = f"https://{pod_id}/api/v3/tenants/{unique_id}/tags/{tag_id}/values"
    new_headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    new_data = [
        {
            "value": "essential workload",
            "description": "synthetic test"
        }
    ]
    value_response = requests.post(new_url, headers=new_headers, json=new_data)


    try:
        json_response2 = value_response.json()
        if isinstance(json_response2, list) and len(json_response2) > 0: #checks if the json response is a list and has a length greater than 0
            value_id = json_response2[0].get("id", "") 
            if value_id:
                print("Value ID found.")
            else:
                print("Value ID not found in the JSON response.")
    except json.JSONDecodeError:
        print("Error decoding JSON response")
        print("Response text:", value_response.text)
        value_id = ""

    return tag_id, value_id
#assign tag value pair

def assigntagvaluepair(resourcenm: str, unique_id: str, token: str, pod_id: str, tag_id: str, value_id: str):  # assigns tag to resource
    final_url = f"https://{pod_id}/api/v3/tenants/{unique_id}/tags/{tag_id}/values/{value_id}/tagged-entities"
    final_headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }

    resourceid_tag = get_resource_id(resourcenm, token, unique_id)
    final_data = [
        {
            "entityType": "resource",
            "entityId": f"{resourceid_tag}"
        }
    ]
    final_response = requests.post(final_url, headers=final_headers, json=final_data)
    try:
        response_dict = final_response.json()
        if "error" in response_dict or response_dict == {}:
            print("Error assigning tag to resource")
        else:
            print("Tag assigned to resource successfully.")
    except json.JSONDecodeError:
        print("Error decoding JSON response")
        print("Response text:", final_response.text)




def creation_auth(pod_id: str, client_creation: str, creation_secret: str):
    response = requests.post(
        f"https://{pod_id}/tenancy/auth/oauth/token",
        headers={
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "application/json",
        },
        data={
            "grant_type": "client_credentials",
            "client_id": client_creation,
            "client_secret": creation_secret,
        },
    )
    if response.status_code == 200:
        try:
            json_response = response.json()
            access_token = json_response.get("access_token", "")
            return access_token
        except json.JSONDecodeError:
            print("Error decoding JSON response")
            print("Response text:", response.text)
            return None
    else:
        print("Failed to get creation token, please check your credentials and try again.")
        print("Response text:", response.text)
        return None



creation_token = creation_auth(pod_id, client_creation, creation_secret)

#now add create_environment helper
#must feed envname from somewhere else

def basic_environment(envname: str, creation_tok: str, pod_id: str):  # creates a client environment
    url = f"https://{pod_id}/api/v2/tenants/{partner_id}/clients"
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {creation_tok}"
    }
    data = {
        "name": f"{envname}",
        "address": "Client Services, Center",
        "country": "India",
        "timeZone": "Asia/Calcutta",
        "packages": [
            "Hybrid Discovery and Monitoring",
            "Event and Incident Management",
            "Remediation and Automation"
    ]
    }
    response = requests.post(url, headers=headers, json=data)
    if response.status_code == 200:
        try:
            json_response = response.json()
            unique_id = json_response.get("uniqueId", None)
            return unique_id
        except json.JSONDecodeError:
            print("Error decoding JSON response")
            print("Response text:", response.text)
            return None
    else:
        print("Failed to create environment, please check your credentials and try again.")
        print("Response text:", response.text)
        return None




#now resources
def create_dummy_resource(resourcenm: str, unique_id: str, managementprofile: str, token: str): #

    ip = f"{random.randint(1,255)}.{random.randint(1, 255)}.{random.randint(1, 255)}.{random.randint(1, 255)}"
    
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "resourceName": resourcenm,
        "hostName": resourcenm,
        "resourceType": "Linux",
        "managementProfile": f"{managementprofile}",
        "availability": True,


        
       
        "resourceNetworkInterface": [ 
        {
            "ipAddressType": "DHCP",
            "ipAddress": f"{ip}" #random ip address

        }
        ]


        
        


    }
    response = requests.post(
        f"https://{pod_id}/api/v2/tenants/{unique_id}/resources",
        headers=headers,
        json=data
    )
    if response.status_code == 200:
        print(f"Resource {resourcenm} created successfully.")
    else:
        print(f"Failed to create resource {resourcenm}.")
        print("Response text:", response.text)

#tag value and assign tag value pair
def create_numerous_resources(x: int, unique_id: str, managementprofile: str, token: str): #must change this to take values from the alert dump can change alert dump later
    universal_pool = ["VG-17.0.0-QA-Automation-DND", "hpeopsvc.wwtpoc.local", "BBMCC_SAN"]
    #snmp, https
    switches = ["NYC-VMWare-WLC", "SFO-VMWare-Controller", "NYC-VMWare-NEXUS9000-SWITCH"]
    #link down, tcp..
    router = ["HPE-IOS-C12KPRP-P-", "HPE-IOS-C13KPRP-P-", "HPE-IOS-C14KPRP-P-"]
    #for http errors, dns is edge case for one of them
    http=  ["Http_pod_", "HTTP_Server_", "HTTP_ProxyServer_HOU"]
    
    dns = ["ARUBA_DNS_ATL", "DNS_Server_HOU"]
    name_list = []
    for i in range(x):
        list_name = random.choice([universal_pool, switches, router, http, dns]) #randomly select a list from the universal pool of resources to create a resource from
        
        
        resource_name = random.choice(list_name)
        resource_name_with_suffix = f"{resource_name}{random.randint(10, 90)}" #add a random number to the end of the resource name to make it unique 
        resourcenm = resource_name_with_suffix
        create_dummy_resource(resourcenm, unique_id, managementprofile, token)
        name_list.append(resourcenm)
    
    return name_list


def terminate_client(pod_id: str, partner_id: str, unique_id: str, token: str):  # terminates the client
    url = f"https://{pod_id}/api/v2/tenants/{partner_id}/clients/{unique_id}/terminate"
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}" # use creation token here
    }
   
    response = requests.post(url, headers=headers)
    if response.status_code == 200:
        print("Dummy client has been deleted. Please use /terminate1 to reinitialize the current generator.")
        return True
    
    
def management_profile(token: str, unique_id: str, managementprofile: str):
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/managementProfiles"
    data = {
        "name": f"{managementprofile}",
        "description": "test",
        "type": "Gateway"
    }

    response = requests.post(url, headers=headers, json=data)
    #error handling
    if response.status_code == 200:
        print("Management profile created successfully.")
#will debug later, first define the functions










#this is a dic








#this correctly loads all the proper variables required

@app.get("/scengen/environments")
def avail_envs():
    return {
        "types": [
            {
                "basic_environment": "Basic environment includes realistic resources and all of OpsRamp's management packages"
            }
        ]
    }
    
    

#now add rest of functions

#user must provide uuid of environment he aims to delete, this means we must also generate separate uuids for each environment and store those along
#with what type they are





#once an environment is created update boolean value of this
#creating an environment
class EnvironmentRequest(BaseModel):
    name: str
    type: str 

class EnvironmentResponse(BaseModel):
    id: str
#different from pattern ids

 
@app.post("/scengen/environments/create", response_model=EnvironmentResponse)
def post_environment(env_req: EnvironmentRequest):
    global active_environments #dictionary of active environements
    #active environmnets is dictionary of names and their unique ids
    if env_req.name in active_environments.values():
        
        raise HTTPException(status_code=500, detail = f"Client {env_req.name} already exists, please use a different name")
    
    
        
        
        
    if env_req.type == "basic_environment": #will add more cases for different types of environments in future
        current_uuid = basic_environment(env_req.name, creation_token, pod_id) #creates a standard environment, but does not create resources
        
        
    else:
        print("Invalid environment type")
        raise HTTPException(status_code=500, detail="Invalid environment type: Get list of available environments using /scen-gen/environments")
    if current_uuid is not None:
        print("Creating resources for environment")
        global resource_pairing
        
        management_profile(token = creation_token, unique_id= current_uuid, managementprofile= management_profile) #based on what name they provide
        #must make sure multiple management profiles arent created
        
        
        rnames = create_numerous_resources(5, current_uuid, management_profile, creation_token)  #must also somehow populate dictionary of resource ids that each environment will have
        #this automatically gets the resource names, but have to store this somewhere for future randomization, problem is fixed because everything is
        #in the same file now
        #assign tag value pairs for each value
        
        
        templist = [] 
        for name in rnames: #populate a global list for this resource named after the environment
            r_id = get_resource_id(name, token = creation_token, unique_id= current_uuid)
            templist.append(r_id)
        
        
        #assign tags to each value in temp list
        #must first create tag, value
        tag_id, value_id = tagvaluepair(unique_id = current_uuid, token = creation_token, pod_id = pod_id)
        
        
        for names in rnames:
            assigntagvaluepair(resourcenm = names, unique_id= current_uuid, token = creation_token, pod_id= pod_id, tag_id= tag_id, value_id= value_id)
            #make sure that it properly gets the resource ids, , but if not its fine because we still have the actual resource ids
        
        #now each resouirce is properly tagged
        
        
        global resourceids
        global active_regimes #declare so we can edit it
        
        resourceids[current_uuid] = templist #assigning the value of the current environment id to the resource id list of its resources
        #can use this stream to randomly access
        #must now debug this portion
        
        
            
        
        
        #create value in dictionary for resourceids
        
        resource_pairing[current_uuid] = rnames #can now randomly access
        
        
        
        
        
        active_environments[current_uuid] = env_req.name #add the environment to the active environments so here we can query
        
        default_regime_status = {
        'regime_1': False,
        'regime_2': False,
        'regime_3': False,
        'regime_4': False,
        'regime_5': False
        }
        active_regimes[current_uuid] = default_regime_status
        
        
        default_pattern_status = {
        'Post_Critical_Recurring': False,
        'Post_Critical_Constant': False,
        'Post_Heal_Recurring': False,
        'Post_Heal_Constant': False,
        'Post_Warning_Recurring': False,
        'Post_Warning_Constant': False,
        'Generic_Constant': False,
        'Generic_Recurring': False
        }
        active_patterns[current_uuid] = default_pattern_status
        
        
        #dictionary will be unique id, then value will be dictionary of which are active paired with the id
        
        #now go to pattern definitions, and when they are called they must update this accordingly
        
    
        
        
        
        #have to check if unique id exists first then access and update
        #dictionary of keys
        #if there is multiple keys
        # Example of setting one regime to active
        #regime_status[unique_id]['regime_2'] = True
        #now whenever regime is active, if it is set to true for that client reject the regime, must pause the regime first
        
        

        
        
        
       
        #in the future, users must specify what they want to do according to this signature
        
        

        return EnvironmentResponse(id=current_uuid)
    else:
        print("Failed to create environment")
        raise HTTPException(status_code=500, detail="Invalid credentials/format, environment name may already be taken")


#edit this debug
@app.delete("/scengen/environments/{id}/active-streams") #must also now delete the resource names, and when streams are used they must query this same resource
def delete_environment(id: str):
    global active_environments
    if id in active_environments:
        if terminate_client(pod_id, partner_id, id, creation_token): #terminating client must also get
            del active_environments[id] 
            del resource_pairing[id]
            del resourceids[id] #this deletes the resources technically, terminate client means delete
            return {"message": "Environment has been deleted"}
    raise HTTPException(status_code=404, detail="Environment not found")



@app.get("/scengen/environments/active-environments") 
def get_active_environments():
    if not active_environments:
        return {"results": []}  # Return an empty results list if no environments are active
    return active_environments











#pattern sending api begins, all it does is partitioning  -------------

#pattern api helper functions


def heal_specific_alerts(alertid: str, unique_id: str, token: str):
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "description": "close a ticket"
    }
    response = requests.post(
        f"https://{pod_id}/api/v2/tenants/{unique_id}/alerts/{alertid}/actions/heal",
        headers=headers,
        json=data
    )
    if response.status_code == 200:
        print("Alert healed successfully.")
        return True
    else:

        print("Failed to heal alert. Trying again. If in step mode use /continue to move to the next step.")
        print("Response text:", response.text)
        return False

def find_alertid(token: str, unique_id: str):
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "objectType": "alert",
        "filterCriteria": "currentState = \"Critical\""
    }
    response = requests.post(
        f"https://{pod_id}/opsql/api/v3/tenants/{unique_id}/queries",
        headers=headers,
        json=data
    )
    try:
        response_dict = response.json()
        alert_id = response_dict["results"][0]["id"]
        if alert_id:
            print("Alert ID found.")
            return alert_id
        else:
            print("Alert ID not found in the JSON response.")
            return None
    except json.JSONDecodeError:
        print("Error decoding JSON response")
        print("Response text:", response.text)
        return None

def get_resource_id(resourcename: str, token: str, unique_id: str):  # finds resource id for any resourcename
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "objectType": "resource",
        "fields": [
            "id"
        ],
        "filterCriteria": f"name CONTAINS \"{resourcename}\""
    }
    url = f"https://{pod_id}/opsql/api/v3/tenants/{unique_id}/queries"
    response = requests.post(
        url=url,
        headers=headers,
        json=data
    )
    try:
        json_response = response.json()
    # Get the list from 'results', default to an empty list if 'results' is not found
        results = json_response.get("results", [])
    
    # Initialize resourceid as an empty string
        resourceid = ""
    
    # Check if the list is not empty before accessing its first item
        if results:
        # Safely access the first item and then get the 'id', default to an empty string if 'id' is not found
            resourceid = results[0].get("id", "")
    
        if resourceid:
            print("Resource ID found.")
        else:
            print("Resource ID not found in the JSON response.")
    except json.JSONDecodeError:
        print("Error decoding JSON response")
        print("Response text:", response.text)
        resourceid = ""
   
    return resourceid

def post_critical_alert(resourcename: str, unique_id: str, token: str, alerttime:str, resourceid:str):  # finds resource id for any resourcename, then posts a critical alert to that resource

    #must include device information
    #is given resource id, just needs the resource name
    #right here, must also get resource name
    
    
    universal_pool = [r"VG-17\.0\.0-QA-Automation-DND\d{2}", r"hpeopsvc\.wwtpoc\.local\d{2}", r"BBMCC_SAN\d{2}"]
    switches = [r"NYC-VMWare-WLC\d{2}", r"SFO-VMWare-Controller\d{2}", r"NYC-VMWare-NEXUS9000-SWITCH\d{2}"]
    router = [r"HPE-IOS-C12KPRP-P-\d{2}", r"HPE-IOS-C13KPRP-P-\d{2}", r"HPE-IOS-C14KPRP-P-\d{2}"]
    http = [r"Http_pod_\d{2}", r"HTTP_Server_\d{2}", r"HTTP_ProxyServer_HOU\d{2}"]
    namebrand = [r"ARUBA_DNS_ATL\d{2}", r"DNS_Server_HOU\d{2}"]
    
    
    uni, switch, rout, http_flag, name_brand = False, False, False, False, False

    # directly check for regex match in the respective lists
    if any(re.match(pattern, resourcename) for pattern in universal_pool):
        uni = True
    elif any(re.match(pattern, resourcename) for pattern in switches):
        switch = True
    elif any(re.match(pattern, resourcename) for pattern in router):
        rout = True
    elif any(re.match(pattern, resourcename) for pattern in http):
        http_flag = True
    elif any(re.match(pattern, resourcename) for pattern in namebrand):
        name_brand = True
    
    #check here what resource name is in... then have the subsequent alert data correspond to that resource name
    
    
    #remove the random.rand int, then add it after the check is made
    
    switch_dict = {
        "switch1": {
        "app": "OPSRAMP",
        "component": "Ethernet1/47",
        "metric": "network.interface.status",
        "description": "Critical - Ethernet1/47 (Alias - ), Hostname: ops-sjc-lab2-software1, Metric Name: network.interface.status, Interface Name: Ethernet1/47, Severity: Critical, Admin Status: 1, Operational Status: down(2), Reason: Ethernet1/47 operational status is down(2)",
        "subject": "Critical - Ethernet1/47 (Alias - ), Hostname: ops-sjc-lab2-software1,Metric Name: network.interface.status, Interface Name: Ethernet1/47, Severity: Critical, Admin Status: 1, Operational Status: down(2), Reason: Ethernet1/47 operational status is down(2)",
        "alerttype": "MONITORING",
        "resourcetype": "Switch"
        
    },
        
        "switch2": {
            "app": "OPSRAMP",
            "component": f"SFP 0.{random.randint(1,100)}",
            "resourcetype": "Switch",
            "description": "Severity: Critical, Metric Name: advaENS_VirtualEdge_SFPRxPowerStatus, SFP Idx Name: 'SFP 0.5', SFP Rx Power Status - NotOK (NEQIC OK)",
            "subject": "Severity: Critical, Metric Name: advaENS_VirtualEdge_SFPRxPowerStatus, SFP Idx Name: 'SFP 0.5', SFP Rx Power Status - NotOK (NEQIC OK)",
            "alerttype": "MONITORING",
            "metric": "advaENS_VirtualEdge_SFPRxPowerStatus"
           
    }
        
    }
    http_dict = {
        
    
        
        "server2": {
            
            "app": "OPSRAMP",
            "component": f"OpsRamp_testing{random.randint(1,100)}",
            "metric": "FILESIZE",
            "resourcetype": "Linux",
            "alerttype": "MONITORING",
            "description": "Size of file /var/log/opsramp/agenet.log is 1896749 Bytes",
            "subject": "Size of file /var/log/opsramp/agenet.log is 1896749 Bytes"
            
        },
        "server3": {
            
            
            
            
            
            "app": "OPSRAMP",
            "description": "Problem with HTTP, response time for HTTP_proxy on system level(http://www.google.com) from 'Classic_Gateway_Patch_17.2.0' response time is 107 ms, defined threshold is 90ms",
            "component": f"Classic_Gateway_Patch_17.2.{random.randint(1,10)}",
            "resourcetype": "Synthetics",
            "alerttype": "MONITORING",
            "metric": "synthetic.response.time",
            "subject": "Problem with HTTP, response time for HTTP_proxy on system level(http://www.google.com) from 'Classic_Gateway_Patch_17.2.0' response time is 107 ms, defined threshold is 90ms"
            
            
        }
        
      
        }
    
    
    router_dict = {
        
        "router1": {
            "app": "OPSRAMP",
            "description": "Failed to connect to 127.0.0.1 on 222 port. Error Info: dial tcp 0.0.0.0:222: connect: connection refused",
            "component": f"127.0.0.1@@{random.randint(100, 222)}",
            "metric": "tcp.port.monitor",
            "alerttype": "MONITORING",
            "subject": "Failed to connect to 127.0.0.1 on 222 port. Error Info: dial tcp 0.0.0.0:222: connect: connection refused",
            "resourcetype": "Linux"
        },
        
         "router2": {
            
             "app": "OPSRAMP",
            "description": "Critical Alert: Additional Info: SNMP requests are timed out for the following reasons: 1. The target machine does not have SNMP enabled or does not allow SNMP request from gateway. 2. The target machine is not up. 3. The SNMP credential may be different or community name is wrong. 4. The listening port of SNMP agent is different than the port mentioned on device credential. 5. The SNMP agent may be slow in responding to the request. 6. The SNMP type credential set may not be assigned to device. 7. The target machine is not assigned with ipaddress.",
            "component": f"vmware-esxi{random.randint(1,100)}",
            "resourcetype": "Synthetics",
            "alerttype": "MONITORING",
            "metric": "snmp.response.timeout",
            "subject": "Critical Alert: Additional Info: SNMP requests are timed out for the following reasons: 1. The target machine does not have SNMP enabled or does not allow SNMP request from gateway. 2. The target machine is not up. 3. The SNMP credential may be different or community name is wrong. 4. The listening port of SNMP agent is different than the port mentioned on device credential. 5. The SNMP agent may be slow in responding to the request. 6. The SNMP type credential set may not be assigned to device. 7. The target machine is not assigned with ipaddress."
        
        
            
            
            
        }
        
    }
    
    generic_dict = {
        
        "server1": {
            
            
        "app": "OPSRAMP",
        "description": "The disk /dev/shm is in read-only mode.",
        "component": f"/dev/shm{random.choice(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j'])}",
        "metric": "DISKSTATE",
        "resourcetype": "Linux",
        "alerttype": "MONITORING",
        "subject": "The disk /dev/shm is in read-only mode."
        }
    }
    
    namebrand_dict = {
        
    
        
        "vmware1": {
        "app": "OPSRAMP",
        
        "component": f"Power Supply 1 Status 0 ; Failure status {random.randint(1,100)}",
        "metric": "vmware.esx.sensor.health-state",
        "resourcetype": "VMWareHost",
        "subject": "Critical - Power Supply 1 Status 0: Failure status, vCenter/ESX hostname: esx-dev-lab25 https://172.26.1.222:443/sdk, Metric Name: vmware.esx.sensor.health-state, Metric code: vmware.esx.sensor.health-state, Component: Power Supply 1 Status 0: Failure status, Severity: Critical, Value: Non-recoverable Error(30), Reason: Non-recoverable Error(30) (IN_LIST 20,25,30)",
        "description": "Critical - Power Supply 1 Status 0: Failure status, vCenter/ESX hostname: esx-dev-lab25 https://172.26.1.222:443/sdk, Metric Name: vmware.esx.sensor.health-state, Metric code: vmware.esx.sensor.health-state, Component: Power Supply 1 Status 0: Failure status, Severity: Critical, Value: Non-recoverable Error(30), Reason: Non-recoverable Error(30) (IN_LIST 20,25,30)",
        "alerttype": "MONITORING"
    },
        "wvmware2": {
        "app": "OPSRAMP",
        "description": "Critical - , vCenter/ESX hostname: vcenter-sjc02.opsramp.lab https://172.25.0.12:443/sdk, Metric Name: vmware.cpu.usage.average, Metric code: vmware.cpu.usage.average, Component: , Severity: Critical, Value: 100%, Reason: 100% (>= 80)",
        "metric": "vmware.cpu.usage.average",
        "subject": "Critical - , vCenter/ESX hostname: vcenter-sjc02.opsramp.lab https://172.25.0.12:443/sdk, Metric Name: vmware.cpu.usage.average, Metric code: vmware.cpu.usage.average, Component: , Severity: Critical, Value: 100%, Reason: 100% (>= 80)",
        "resourcetype": "Synthetics",
        "alerttype": "MONITORING",
        "component": f"vmware-cpu-usage.average{random.randint(1,100)}"
    },
        
        "vmware3": {
        "app": "OPSRAMP",
        "description": "Critical - vmware-netdumper, Metric Name: com.vmware.appliance.version1.service.status, Component: vmware-netdumper, Severity: Critical, Value: Stopped(0), Reason: Stopped(0) (=0)",
        "component": f"vmware-netdumper{random.randint(1,100)}",
        "metric": "com.vmware.appliance.version1.service.status",
        "alerttype": "MONITORING",
        "subject": "Critical - vmware-netdumper, Metric Name: com.vmware.appliance.version1.service.status, Component: vmware-netdumper, Severity: Critical, Value: Stopped(0), Reason: Stopped(0) (=0)",
        "resourcetype": "Synthetics"
    }
    
        
        
        
            
    }
    all_dicts = list(switch_dict.values()) + list(http_dict.values()) + list(router_dict.values()) + list(generic_dict.values()) + list(namebrand_dict.values())
    
    selected_dict = None
    if switch:
        selected_dict = random.choice(list(switch_dict.values()))
    elif http_flag:
        selected_dict = random.choice(list(http_dict.values()))
    elif rout:
        selected_dict = random.choice(list(router_dict.values()))
    elif uni:
        selected_dict = random.choice(all_dicts)
    elif name_brand:
        selected_dict = random.choice(list(namebrand_dict.values()))
    
    
    if selected_dict:
        # Example: Use the selected dictionary to build your alert
        app = selected_dict['app']
        component = selected_dict['component']
        metric = selected_dict['metric']
        description = selected_dict['description']
        subject = selected_dict['subject']
        alerttype = selected_dict['alerttype']
        resourcetype = selected_dict['resourcetype']
    
    
     
    

    





    response = requests.post(
        f"https://{pod_id}/api/v2/tenants/{unique_id}/alert",
        headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}" #use creation token here
        },
        json={
        "serviceName": metric,
        "resource": {
            "id": f"{resourceid}",
            "type": resourcetype
          },
        "subject": subject,
        "alertTime": f"{alerttime}",
        "currentState": "CRITICAL",
        "alertType": alerttype,
        "app": app,
        "component": component,
        "description": description
        
                },
        )
    try:
        if response.ok:
            
            print("Alert posted successfully.")
            return True
        else:
            print(f"Alert not posted successfully: {response.text}")
            return False
    except json.JSONDecodeError:
        print("Error decoding JSON response")
        print("Response text:", response.text)




                

#post warning alerts
def post_warning_alert(resourcename: str, unique_id: str, token: str, alerttime:str, resourceid: str):  # finds resource id for any resourcename, then posts a critical alert to that resource

    #must include device information
    
    #right here, must also get resource name
    
    
    
    universal_pool = [r"VG-17\.0\.0-QA-Automation-DND\d{2}", r"hpeopsvc\.wwtpoc\.local\d{2}", r"BBMCC_SAN\d{2}"]
    http = [r"Http_pod_\d{2}", r"HTTP_Server_\d{2}", r"HTTP_ProxyServer_HOU\d{2}"]
    switches = [r"NYC-VMWare-WLC\d{2}", r"SFO-VMWare-Controller\d{2}", r"NYC-VMWare-NEXUS9000-SWITCH\d{2}"]
    router = [r"HPE-IOS-C12KPRP-P-\d{2}", r"HPE-IOS-C13KPRP-P-\d{2}", r"HPE-IOS-C14KPRP-P-\d{2}"]
    namebrand = [r"ARUBA_DNS_ATL\d{2}", r"DNS_Server_HOU\d{2}"]
    
    
    
    
    
    generic, warning = False, False

    # directly check for regex match in the respective lists
    if any(re.match(pattern, resourcename) for pattern in universal_pool):
        generic = True
 
    elif any(re.match(pattern, resourcename) for pattern in http):
        warning = True
    elif any(re.match(pattern, resourcename) for pattern in switches):
        warning = True
    elif any(re.match(pattern, resourcename) for pattern in router):
        warning = True
    elif any(re.match(pattern, resourcename) for pattern in namebrand):
        warning = True
    
    #check here what resource name is in... then have the subsequent alert data correspond to that resource name
    
    #remove the random.rand int, then add it after the check is made
    
    
   
    
    
    generic_dict = {
        
        "server1": {
            
            
        "app": "OPSRAMP",
        "description": "The disk /dev/shm is in read-only mode.",
        "component": f"/dev/shm{random.choice(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j'])}",
        "metric": "DISKSTATE",
        "resourcetype": "Linux",
        "alerttype": "MONITORING",
        "subject": "The disk /dev/shm is in read-only mode."
        },
        "server2": {
            
            "app": "OPSRAMP",
            "component": f"OpsRamp_testing{random.randint(1,100)}",
            "metric": "FILESIZE",
            "resourcetype": "Linux",
            "alerttype": "MONITORING",
            "description": "Size of file /var/log/opsramp/agenet.log is 1896749 Bytes",
            "subject": "Size of file /var/log/opsramp/agenet.log is 1896749 Bytes"
            
        }
    }
    
    warning_dict = {
    "warning_1": {
        
        "app": "OPSRAMP",
        "description": "Warning. system.memory.physical.utilization on the device is 71% Physical Memory Usage: 71%, Virtual Memory Usage: 16%, Total Physical Memory: 4013992 KB, USED Physical Memory: 2861664 KB, Free Physical Memory: 1152328 KB, Cached Physical Memory: 884828 KB, Total Swap Memory: 4025340 KB, Used Swap Memory: 630016 KB, Free Swap Memory: 3395324",
        "component": f"system.memory.physical.utilization{random.randint(1,50)}",
        "metric": "system.memory.usage.utilization",
        "resourcetype": "Linux",
        "alerttype": "MONITORING",
        "subject": "Warning. system.memory.physical.utilization on the device is 71% Physical Memory Usage: 71%, Virtual Memory Usage: 16%, Total Physical Memory: 4013992 KB, USED Physical Memory: 2861664 KB, Free Physical Memory: 1152328 KB, Cached Physical Memory: 884828 KB, Total Swap Memory: 4025340 KB, Used Swap Memory: 630016 KB, Free Swap Memory: 3395324"
    },
    "warning_2": {
        "app": "OPSRAMP",
        "description": "resource reached Warning state on Disk /., Disk partition Details: Disk / is Warning. Total-3.80 GB Used-2.42 GB (64.00%); Free-1.36 GB (36.00%);",
        "component": f"CPU{random.randint(1,100)}",
        "metric": "system.disk.usage.utilization",
        "alerttype": "MONITORING",
        "subject": "resource reached Warning state on Disk /., Disk partition Details: Disk / is Warning. Total-3.80 GB Used-2.42 GB (64.00%); Free-1.36 GB (36.00%);",
        "resourcetype": "Linux"
        
    },
    "warning_3": {
        "app": "OPSRAMP",
        "description": "Problem with DNS, response time for dns api temp(www.google.com) from 'London, England, UK'. response time is 135 ms, defined threshold is 200 ms.",
        "component": f"dns api temp{random.randint(1,100)}",
        "metric": "synthetic.response.time",
        "resourcetype": "Synthetics",
        "alerttype": "MONITORING",
        "subject": "Problem with DNS, response time for dns api temp(www.google.com) from 'London, England, UK'. response time is 135 ms, defined threshold is 200 ms."
    },
    "warning_4": {
        "app": "OPSRAMP",
        "description": "Problem with HTTPS, response time for HTTPS dec 4(https://www.google.com) from 'London, England, UK'. response time is 155 ms, defined threshold is 100 ms.",
        "component": f"Main Server{random.randint(1,100)}",
        "metric": "synthetic.response.time",
        "resourcetype": "Synthetics",
        "alerttype": "MONITORING",
        "subject": "Problem with HTTPS, response time for HTTPS dec 4(https://www.google.com) from 'London, England, UK'. response time is 155 ms, defined threshold is 100 ms."
    
    }
    }
    
   
        
        
        
        
            
    
    
    
    selected_dict = None
    if generic:
        selected_dict = random.choice(list(generic_dict.values()))
    elif warning:
        selected_dict = random.choice(list(warning_dict.values()))

    
    
    if selected_dict:
        # Example: Use the selected dictionary to build your alert
        app = selected_dict['app']
        component = selected_dict['component']
        metric = selected_dict['metric']
        description = selected_dict['description']
        subject = selected_dict['subject']
        alerttype = selected_dict['alerttype']
        resourcetype = selected_dict['resourcetype']
    
    
     
    

    





    response = requests.post(
        f"https://{pod_id}/api/v2/tenants/{unique_id}/alert",
        headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}" #use creation token here
        },
        json={
        "serviceName": metric,
        "resource": {
            "id": f"{resourceid}",
            "type": resourcetype
          },
        "subject": subject,
        "alertTime": f"{alerttime}",
        "currentState": "WARNING",
        "alertType": alerttype,
        "app": app,
        "component": component,
        "description": description
        
                },
        )
    try:
        if response.ok:
            
            print("Alert posted successfully.")
            return True
        else:
            print(f"Alert not posted successfully: {response.text}")
            return False
    except json.JSONDecodeError:
        print("Error decoding JSON response")
        print("Response text:", response.text)







#find alert id








def wait_if_paused(job_id):
    global job_pause_flags
    while job_pause_flags.get(job_id, False):
        time.sleep(1)  # Check every second if the job is unpaused

#Function definitions, heal has to be changed to a regime
def combinationrec(unique_id: str, token: str, job_id: str):
    """
    Function to combine all recurring tasks (post_and_heal, post_alerts, warning_alerts)
    with a time interval of 300 seconds.
    """
    global stop_flags
    stop_flags[job_id] = False  # Initialize stop flag for this job

    while not stop_flags[job_id]:  # Run while the stop flag is False
        wait_if_paused(job_id)  # Pause the job if flagged for pausing

        # Call post_and_heal with a 300-second interval
        post_and_heal(unique_id, token, job_id, generic = True)

        # Call post_alerts with a 300-second interval
        post_alerts(unique_id, token, job_id, generic = True)

        # Call warning_alerts with a 300-second interval
        warning_alerts(unique_id, token, None, job_id, generic = True)  # Assuming pod_id is None here

        # Add a delay between iterations
        time.sleep(10)  # Interval for recurring tasks


def combinationgen(unique_id: str, token: str, job_id: str):
    """
    Function to combine all general tasks (post_and_heal, post_alerts, warning_alerts)
    with a time interval of 10 seconds.
    """
    global stop_flags
    stop_flags[job_id] = False  # Initialize stop flag for this job
    active_patterns[unique_id]['Generic_Constant'] = True
    if active_patterns[unique_id]['Generic_Recurring'] == True:
        raise Exception("Generic_Recurring is already running. Stop it before starting Generic_Constant.")
    
    
    

        
        
        
        
       
    while not stop_flags[job_id]: 
        wait_if_paused(job_id)  # Pause the job if flagged for pausing

        # Call post_and_heal with a 10-second interval
        post_and_heal(unique_id, token, job_id, generic = True) #third flag

        # Call post_alerts with a 10-second interval
        post_alerts(unique_id, token, job_id, generic = True)

        # Call warning_alerts with a 10-second interval
        warning_alerts(unique_id, token, job_id, generic = True)  # Assuming pod_id is None here

        # Add a delay between iterations
        time.sleep(5)
    
    active_patterns[unique_id]['Generic_Constant'] = False
    
    
    #later mpa these to their ids and portray active patterns like this in json
    

def post_and_heal(unique_id: str, token: str, job_id: str, generic: bool = False):
    global stop_flags
    stop_flags[job_id] = False  # Initialize stop flag for this job
    
    
    #can only start this when generic constant is not true, then double check fi i
    #keep paused stream, integrate
    
    
    
    if generic == True:
        active_patterns[unique_id]['Post_Heal_Constant'] == False
    else:
         active_patterns[unique_id]['Post_Heal_Constant'] == True
        
    while not stop_flags[job_id]:  # Continue as long as the stop flag is False
        # Posting phase
        wait_if_paused(job_id)  # Wait if paused
        #for pause just say its still active, have to make sure there is unpause though..
        count = 0
        alert_time = datetime.datetime.now() - datetime.timedelta(minutes=3)
        while count < 10 and not stop_flags[job_id]:  # Post up to 10 alerts or until stopped
            # Randomly select a resource name and get its ID
            diffname = random.choice(resource_pairing[unique_id])
            resourceid_name = get_resource_id(resourcename=diffname, token=creation_token, unique_id=unique_id)

            # Post a critical alert
            success = post_critical_alert(
                resourcename=diffname,
                unique_id=unique_id,
                token=token,
                alerttime=alert_time.strftime('%Y-%m-%d %H:%M:%S'),
                resourceid=resourceid_name
            )
            if success:
                count += 1

        # Optional sleep to control the frequency of posting
        time.sleep(10)

        # Healing phase
        healed_count = 0
        while healed_count < 4 and not stop_flags[job_id]:  # Heal up to 5 alerts or until stopped
            wait_if_paused(job_id)  # Wait if paused, and if paused update status to paused, fix pause function

            # Find an alert ID and heal it
            alertid = find_alertid(token=token, unique_id=unique_id)
            if alertid and heal_specific_alerts(alertid=alertid, unique_id=unique_id, token=token):
                healed_count += 1

        
        time.sleep(10)
    
    active_patterns[unique_id]['Post_Heal_Constant'] = False
    

def postr_and_heal(unique_id: str, token: str, job_id: str, generic: bool = False):
    global stop_flags
    stop_flags[job_id] = False  # Initialize stop flag for this job
    
    active_patterns[unique_id]['Post_Heal_Recurring'] = True

    while not stop_flags[job_id]:  # Continue as long as the stop flag is False
        # Posting phase
        wait_if_paused(job_id)  # Wait if paused
        
        count = 0
        alert_time = datetime.datetime.now() - datetime.timedelta(minutes=3)
        while count < 10 and not stop_flags[job_id]:  # Post up to 10 alerts or until stopped
            # Randomly select a resource name and get its ID
            diffname = random.choice(resource_pairing[unique_id])
            resourceid_name = get_resource_id(resourcename=diffname, token=creation_token, unique_id=unique_id)

            # Post a critical alert
            success = post_critical_alert(
                resourcename=diffname,
                unique_id=unique_id,
                token=token,
                alerttime=alert_time.strftime('%Y-%m-%d %H:%M:%S'),
                resourceid=resourceid_name
            )
            if success:
                count += 1

        # Optional sleep to control the frequency of posting
        time.sleep(5)

        # Healing phase
        healed_count = 0
        while healed_count < 5 and not stop_flags[job_id]:  # Heal up to 5 alerts or until stopped
            wait_if_paused(job_id)  # Wait if paused

            # Find an alert ID and heal it
            alertid = find_alertid(token=token, unique_id=unique_id)
            if alertid and heal_specific_alerts(alertid=alertid, unique_id=unique_id, token=token):
                healed_count += 1

        # Optional sleep to control the frequency of healing
        time.sleep(120)
    
    active_patterns[unique_id]['Post_Heal_Recurring'] = False
    



def post_alerts(unique_id: str, token: str, job_id: str, generic: bool = False):
    """
    Function to post multiple critical alerts for a job. Runs until stopped by the stop flag.
    """
    global stop_flags
    stop_flags[job_id] = False  # Initialize stop flag for this job
    
    active_patterns[unique_id]['Post_Critical_Constant'] = True

    while not stop_flags[job_id]:  # Run while the stop flag is False
        wait_if_paused(job_id)  # Pause the job if flagged for pausing

        # Posting multiple critical alerts
        count = 0
        alert_time = datetime.datetime.now() - datetime.timedelta(minutes=3)
        while count < 10 and not stop_flags[job_id]:  # Post up to 10 alerts or until stopped
            diffname = random.choice(resource_pairing[unique_id])  # Select a resource name
            resourceid_name = get_resource_id(resourcename=diffname, token=creation_token, unique_id=unique_id)

            # Post the critical alert
            post_critical_alert(
                resourcename=diffname,
                unique_id=unique_id,
                token=token,
                alerttime=alert_time.strftime('%Y-%m-%d %H:%M:%S'),
                resourceid=resourceid_name
            )
            count += 1

        # Optional delay to control frequency
        time.sleep(10)
    
    active_patterns[unique_id]['Post_Critical_Constant'] = False

#update stream catalog to account for recurring
#this one sleeps for 5 minutes

def postr_alerts(unique_id: str, token: str, job_id: str, generic: bool = False):
    """
    Function to post multiple critical alerts for a job. Runs until stopped by the stop flag.
    """
    global stop_flags
    stop_flags[job_id] = False  # Initialize stop flag for this job
    active_patterns[unique_id]['Post_Critical_Recurring'] = True

    while not stop_flags[job_id]:  # Run while the stop flag is False
        wait_if_paused(job_id)  # Pause the job if flagged for pausing

        # Posting multiple critical alerts
        count = 0
        alert_time = datetime.datetime.now() - datetime.timedelta(minutes=3)
        while count < 10 and not stop_flags[job_id]:  # Post up to 10 alerts or until stopped
            diffname = random.choice(resource_pairing[unique_id])  # Select a resource name
            resourceid_name = get_resource_id(resourcename=diffname, token=creation_token, unique_id=unique_id)

            # Post the critical alert
            post_critical_alert(
                resourcename=diffname,
                unique_id=unique_id,
                token=token,
                alerttime=alert_time.strftime('%Y-%m-%d %H:%M:%S'),
                resourceid=resourceid_name
            )
            count += 1

        # Optional delay to control frequency
        time.sleep(120) # Adjust sleep duration as needed
    
    active_patterns[unique_id]['Post_Critical_Recurring'] = False


def warning_alerts(unique_id: str, token: str, pod_id: str, job_id: str, generic: bool = False):
    """
    Function to post multiple warning alerts for a job. Runs until stopped by the stop flag.
    """
    global stop_flags
    stop_flags[job_id] = False  # Initialize stop flag for this job
    active_patterns[unique_id]['Post_Warning_Constant'] = True

    while not stop_flags[job_id]:  # Run while the stop flag is False
        wait_if_paused(job_id)  # Pause the job if flagged for pausing

        # Posting multiple warning alerts
        count = 0
        alert_time = datetime.datetime.now() - datetime.timedelta(minutes=5)
        while count < 5 and not stop_flags[job_id]:  # Post up to 10 alerts or until stopped
            diffname = random.choice(resource_pairing[unique_id])  # Select a resource name
            resourceid_name = get_resource_id(resourcename=diffname, token=creation_token, unique_id=unique_id)

            # Post the warning alert
            post_warning_alert(
                resourcename=diffname,
                unique_id=unique_id,
                token=token,
                alerttime=alert_time.strftime('%Y-%m-%d %H:%M:%S'),
                resourceid=resourceid_name
            )
            count += 1

        # Optional delay to control frequency
        time.sleep(10)
    
    active_patterns[unique_id]['Post_Warning_Constant'] = False
                

def warningr_alerts(unique_id: str, token: str, pod_id: str, job_id: str, generic: bool = False):
    """
    Function to post multiple recurring warning alerts for a job. Runs until stopped by the stop flag.
    """
    global stop_flags
    stop_flags[job_id] = False  # Initialize stop flag for this job
    
    active_patterns[unique_id]['Post_Warning_Recurring'] = True

    while not stop_flags[job_id]:  # Run while the stop flag is False
        wait_if_paused(job_id)  # Pause the job if flagged for pausing

        # Posting multiple recurring warning alerts
        count = 0
        alert_time = datetime.datetime.now() - datetime.timedelta(minutes=5)
        while count < 5 and not stop_flags[job_id]:  # Post up to 10 alerts or until stopped
            diffname = random.choice(resource_pairing[unique_id])  # Select a resource name
            resourceid_name = get_resource_id(resourcename=diffname, token=creation_token, unique_id=unique_id)

            # Post the warning alert
            post_warning_alert(
                resourcename=diffname,
                unique_id=unique_id,
                token=token,
                alerttime=alert_time.strftime('%Y-%m-%d %H:%M:%S'),
                resourceid=resourceid_name
            )
            count += 1

        # Optional delay to control frequency
        time.sleep(120)
    
    active_patterns[unique_id]['Post_Warning_Recurring'] = False
    

#now each pattern is a separate job, that job itself will stop which in turn will then stop the alerts


def scheduler_function(unique_id: str, pattern_id: str):  
    """
    Schedules the specified pattern for a given environment.
    """
    global active_jobs, job_pause_flags

    # Validate that the pattern exists
    if pattern_id not in pattern_to_function:
        raise ValueError(f"Pattern {pattern_id} is not supported.")
    
    # Get the function associated with the pattern ID
    selected_function = pattern_to_function[pattern_id]

    # Generate a unique job ID
    job_id = f"{pattern_id}_{uuid.uuid4()}"
    #need to add accordingly
    #adds uuid on top, make sure that scheduler is calling correct pattern
    

    # Initialize pause flag for this job
    job_pause_flags[job_id] = False

    # Submit the function to the executor
    try:
        future = executor.submit(selected_function, unique_id, creation_token, job_id)
        active_jobs[job_id] = future
        print(f"Job {job_id} started and added to the active jobs list.")
        return job_id
    except Exception as e:
        print(f"Failed to start job {job_id}: {e}")
        raise


@app.on_event("shutdown")
def shutdown_executor():
    """
    Ensures the executor is properly shut down when the application stops.
    """
    executor.shutdown(wait=True)

# Function to check status of a job
def check_job_status(job_id: str):
    if job_id in active_jobs:
        job = active_jobs[job_id]
        if job.done():
            print(f"Job {job_id} is complete.")
        else:
            print(f"Job {job_id} is still running.")
    else:
        print(f"Job {job_id} not found.")

# Function to stop a job
def stop_job(job_id: str):
    if job_id in active_jobs:
        job = active_jobs[job_id]
        # Cancel the job if it's still running
        if not job.done():
            job.cancel()
            print(f"Job {job_id} has been stopped.")
        del active_jobs[job_id]
        del job_pause_flags[job_id]
    else:
        print(f"Job {job_id} not found.")

# Function to pause a job
def pause_job(job_id: str):
    global job_pause_flags
    if job_id in job_pause_flags:
        job_pause_flags[job_id] = True
        print(f"Job {job_id} is paused.")
    else:
        print(f"Job {job_id} not found.")

# Function to resume a job
def resume_job(job_id: str):
    global job_pause_flags
    if job_id in job_pause_flags:
        job_pause_flags[job_id] = False
        print(f"Job {job_id} is resumed.")
    else:
        print(f"Job {job_id} not found.")


stream_catalog = [
    # Combination, postheal, post, warning
    # Create pattern dict for proper calling

    {  # Combination gen
        "id": "1d9cfh12-34cd-jfsi-9c6f-7d2c2cfe4f5a",
        "name": "Generic - Constant",
        "description": "Generates a steady stream of various types of alerts to the environment"
    },
    {  # Combination recurring
        "id": "2a7dfb23-45ef-hytk-8a9g-6e1b2bfe6g3b",
        "name": "Generic - Recurring",
        "description": "Generates a steady stream of various types of alerts that recur at a predictable interval"
    },
    {
        "id": "3b8egc34-56fg-iuvl-7b8h-5d2c3cfg7h4c",
        "name": "Critical - Constant",
        "description": "Generates a steady stream of different critical alerts to the environment"
    },
    {
        "id": "4c9fdh45-67gh-jwvm-6c9i-4e3c4dgh8i5d",
        "name": "Critical - Recurring",
        "description": "Generates a steady stream of different critical alerts at a predictable interval"
    },
    {
        "id": "5d1geh56-78hi-kxwn-5d1j-3f4c5ehi9j6e",
        "name": "Critical/Healed - Recurring",
        "description": "Generates a steady stream of critical and healed alerts that recur at a predictable interval"
    },
    {
        "id": "6e2hfi67-89ij-lyxo-4e2k-2g5c6fij0k7f",
        "name": "Critical/Healed - Constant",
        "description": "Generates a steady stream of critical and healed alerts to the environment"
    },
    {
        "id": "7f3igj78-9ajk-myzp-3f3l-1h6d7gkj1l8g",
        "name": "Warning - Recurring",
        "description": "Generates a steady stream of warning alerts that recur at a predictable interval"
    },
    {
        "id": "8g4hjk89-abkl-nazq-2g4m-0i7e8hkl2m9h",
        "name": "Warning - Constant",
        "description": "Generates a steady stream of warning alerts to the environment"
    }
]



# #remove and active stream
pattern_to_function = {
    "1d9cfh12-34cd-jfsi-9c6f-7d2c2cfe4f5a": combinationgen,  # Generic - Constant
    "2a7dfb23-45ef-hytk-8a9g-6e1b2bfe6g3b": combinationrec,  # Generic - Recurring
    "3b8egc34-56fg-iuvl-7b8h-5d2c3cfg7h4c": post_alerts,  # Critical - Constant
    "4c9fdh45-67gh-jwvm-6c9i-4e3c4dgh8i5d": postr_alerts,  # Critical - Recurring
    "5d1geh56-78hi-kxwn-5d1j-3f4c5ehi9j6e": postr_and_heal,  # Critical/Healed - Recurring
    "6e2hfi67-89ij-lyxo-4e2k-2g5c6fij0k7f": post_and_heal,  # Critical/Healed - Constant
    "7f3igj78-9ajk-myzp-3f3l-1h6d7gkj1l8g": warningr_alerts,  # Warning - Recurring
    "8g4hjk89-abkl-nazq-2g4m-0i7e8hkl2m9h": warning_alerts   # Warning - Constant
    }       
    
    
@app.get("/scen-gen/environments/{id}/streams") #depending on the id, there can be different available stream patterns
def avail_streams(id: str):
    # Currently hardcoded streams, but this could be dynamic in the future based on 'id'
    return {
        "streams": stream_catalog
    }

# Data models for pattern requests and responses
class PatternRequest(BaseModel):
    id: str  # This refers to the stream UUID

#problem, need to figure out how to properly allocate streams, could remove everything but combination gen
class PatternResponse(BaseModel):
    status: str  # The status message after starting/pausing/removing a stream

#need to have a bunch of conditionals based on what the id is, write down what its doing after and see whats missing
@app.post("/scen-gen/alertstreams/{client_uuid}/active-streams", response_model=PatternResponse)
def start_pattern(client_uuid: str, pattern_request: PatternRequest):
    """
    API endpoint to start a pattern for a given client UUID.
    """
    # Check if the environment exists
    if client_uuid not in active_environments: 
        raise HTTPException(status_code=404, detail="Environment does not exist.")
    
    # Check if the pattern ID exists in the predefined list of patterns
    if pattern_request.id not in pattern_to_function:
        raise HTTPException(
            status_code=404,
            detail=f"Pattern with ID {pattern_request.id} not found. Available patterns: {list(pattern_to_function.keys())}"
        )
    
    
    
    
    
    # Check if the client already has an active stream for this pattern ID
    for active_stream in active_patterns[client_uuid]:
        if active_stream["pattern_id"] == pattern_request.id:
            
            
            
            #if it is paused, then simply resume, else go below
            raise HTTPException(
                status_code=400,
                detail=f"Stream for pattern {pattern_request.id} is already active for this client. Only one stream of each type is allowed."
            )
    
    
        
    # Start the stream by calling the scheduler function
    job_id = scheduler_function(client_uuid, pattern_request.id)
    
    # Store the active job for this client
    active_jobs[client_uuid].append({
        "pattern_id": pattern_request.id,
        "job_id": job_id
    })

    return PatternResponse(status=f"Pattern {pattern_request.id} started successfully.")

# Remove an active stream for a client
@app.delete("/scen-gen/alertstreams/{client_uuid}/active-streams", response_model=PatternResponse)
def remove_stream(client_uuid: str, id: str):
    # Check if the client has active streams
    if client_uuid not in active_patterns or not any(job["pattern_id"] == id for job in active_patterns[client_uuid]):
        raise HTTPException(status_code=404, detail="Stream not found for this client.")
    

    # Find the job to remove
    job_to_remove = next(job for job in active_patterns[client_uuid] if job["pattern_id"] == id)
    
    
    # Stop the stream by calling the stop_job function
    stop_job(job_to_remove["job_id"])

    # Remove the job from active_patterns
    active_patterns[client_uuid] = [job for job in active_patterns[client_uuid] if job["pattern_id"] != id]

    return PatternResponse(status=f"Stream {id} removed successfully.")

# Pause a specific stream for a client
class PatternPause(BaseModel):
    id: str  # This refers to the stream UUID

@app.post("/scen-gen/environments/{client_uuid}/paused-streams")
def pause_stream(client_uuid: str, pause_request: PatternPause):
    """
    API endpoint to pause a single alert stream for a given environment.
    Responds with HTTP 200 on success and no response body.
    """
    # Check if the client has active patterns
    
    if client_uuid not in active_patterns:
        raise HTTPException(status_code=404, detail="No active patterns for this environment.")
    

    # Extract the pattern ID from the request
    pattern_id = pause_request.id

    # Check if the pattern ID exists in active patterns
    if not any(job["pattern_id"] == pattern_id for job in active_patterns[client_uuid]):
        raise HTTPException(
            status_code=500,
            detail=f"Stream {pattern_id} not found for this client."
        )
    
    
    

    # Pause the stream by calling the pause_job function
    job_to_pause = next(job for job in active_patterns[client_uuid] if job["pattern_id"] == pattern_id)
    pause_job(job_to_pause["job_id"])

    # Return HTTP 200 with no content
    return Response(status_code=200)

    



@app.get("/scen-gen/alertstreams/{client_uuid}/active-streams")
def return_active_patterns(client_uuid: str):
    if client_uuid not in active_patterns:
        raise HTTPException(status_code=404, detail="No active patterns for this client.")
    return active_patterns[client_uuid]



    











#now add regime definitions and helpers




#regime helpers
#can call this whenever, should also create a supress alerts function, heal combined with suppression
#heals 5 alerts, n
#have to figure out h
def healall_critical(token: str, unique_id: str):
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "objectType": "alert",
        "filterCriteria": "currentState = \"Critical\""
    }
    response = requests.post(
        f"https://{pod_id}/opsql/api/v3/tenants/{unique_id}/queries",
        headers=headers,
        json=data
    )
    try:
        response_dict = response.json()
        alert_ids = [result["id"] for result in response_dict["results"] if "id" in result]
        
         
        if alert_ids:
            print("Critical Alert IDs stored into a list:", alert_ids)
        
        else:
            print("No Alert IDs found in the JSON response.")
            return []
    except json.JSONDecodeError:
        print("Error decoding JSON response")
        print("Response text:", response.text)
        return []
    
    for alert_id in alert_ids:
        heal_specific_alerts(alert_id, unique_id, token)
        

def healall_warning(token: str, unique_id: str):
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "objectType": "alert",
        "filterCriteria": "currentState = \"Warning\""
    }
    response = requests.post(
        f"https://{pod_id}/opsql/api/v3/tenants/{unique_id}/queries",
        headers=headers,
        json=data
    )
    try:
        response_dict = response.json()
        alert_ids = [result["id"] for result in response_dict["results"] if "id" in result]
         
        if alert_ids:
            print("Critical Alert IDs stored into a list:", alert_ids)
        
        else:
            print("No Alert IDs found in the JSON response.")
            return []
    except json.JSONDecodeError:
        print("Error decoding JSON response")
        print("Response text:", response.text)
        return []
    
    for alert_id in alert_ids:
        
        heal_specific_alerts(alert_id, unique_id, token)


def terminate():
    #need to delete the escalation, then 1 group, then
    global pod_id, partner_id, unique_id, creation_token, roster_id, alice_id, john_id, escalation_id, group_id

    delete_escalation(token=creation_token, unique_id=unique_id, escalation_id=escalation_id)

    delete_roster(token=creation_token, unique_id=unique_id, roster_id=roster_id)
    delete_group(token=creation_token, unique_id=unique_id, group_id=group_id)
    delete_user(token=creation_token, unique_id=unique_id, user_id=alice_id)
    delete_user(token=creation_token, unique_id=unique_id, user_id=john_id)


    
    
    #have to update regime dictionary
    


    #probably will have to delete this, because we are not deleting environments
   
def delete_roster(roster_id: str, unique_id: str, token: str):
    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/rosters/{roster_id}"

    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}" #use creation token here
        }
    response = requests.delete(url, headers=headers)

    if response.ok:
        print("Roster deleted successfully.")
    else:
        print("Failed to delete roster.")
        print("Response text:", response.text)



def delete_user(user_id: str, unique_id: str, token: str):
    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/users/{user_id}/TERMINATE"

    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}" #use creation token here
        }
    data = {

        "maskType": "FULL",
        "terminateReason": "not needed anymore"





    }
    response = requests.post(url,json = data,  headers=headers)

    if response.ok:
        print("User deleted successfully.")
    else:
        print("Failed to delete user.")
        print("Response text:", response.text)


def delete_group(group_id: str, unique_id: str, token: str):
    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/userGroups/{group_id}"

    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}" #use creation token here
        }
    response = requests.delete(url, headers=headers)

    if response.ok:
        print("Group deleted successfully.")
    else:
        print("Failed to delete group.")
        print("Response text:", response.text)


def delete_escalation(escalation_id: str, unique_id: str, token: str):
    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/escalations/{escalation_id}"

    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}" #use creation token here
        }
    response = requests.delete(url, headers=headers)

    if response.ok:
        print("Escalation deleted successfully.")
    else:
        print("Failed to delete escalation.")
        print("Response text:", response.text)
def roster(token: str, unique_id: str, group_id: str): #this returns an id, then do separate check for current time and assign roster id based on that
    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/rosters"
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "name": "Service Support",
        "description": "Business critical support",
        "timeZone": {
            "name": "America/Los_Angeles"
        },
        "shiftDetails": [
            {
                "name": "Shift 1",
                "schedule": {
                    "type": "recurring",
                    "startDate": "2024-08-08T15:00:00+0000",
                    "startTime": "8:00:00",
                    "endTime": "7:59:00",
                    "endPattern": {
                        "type": "NEVER"
                    },
                    "pattern": {
                        "type": "weekly",
                        "weekDays": "Monday,Tuesday,Wednesday,Thursday,Friday",
                        "repeatFrequency": 1
                    }
                },
                "userGroups": [
                    {
                        "uniqueId": f"{group_id}",
                        
                    }
                ]
            }
        ]
    }
    response = requests.post(url, headers=headers, json=data)
    json_response = response.json()
    roster_id = json_response.get("id", "")
    if roster_id:
        print(f"Roster created successfully:{roster_id}")
        return roster_id
    else:
        print("Failed to create roster.")
        print("Response text:", response.text)
        return None

def incident_escalation(unique_id: str, token: str, roster: str, envname: str, groupid: str): 
    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/escalations"
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "name": "Auto resolve closed alerts and notify",
        "description": "Test description",
        "resources": [
            {
                "name": f"{envname}",
                "id": f"{unique_id}",
                "type": "CLIENT"
            }
        ],
        "filterCriteria": {
            "matchingType": "ANY",
            "rules": [
                {
                    "isNativeAttribute": True,
                    "key": "Alert : state",
                    "operator": "MATCH",
                    "value": "Critical"
                }
            ]
        },
        "escalationType": "AUTOMATIC_UNTIL_ACKNOWLEDGED_CLOSED_SUPPRESSED",
        "escalations": [
            {
                "waitMins": 5,
                "action": "INCIDENT",
                "incident": {
                    "assigneeGroup": 
                    {
                        "uniqueId": f"{groupid}",
                        "name": "Service Desk Team" 
                    },
                    "priority": "Urgent"
                },
                "updateIncident": {
                "autoResolveIncident": True
                }

            },

            {
                "waitMins": 5,
                "priority": "Low",
                "repeatFrequency": 5,
                "notifyLimitCount": 2,
                "action": "NOTIFICATION",
                "recipients": [
                    {
                        "id": f"{roster}",
                        "name": "Service Support",
                        "type": "ROSTER"
                    }
                ]
            }

        ]
    }
   
    
    response = requests.post(url, headers=headers, json=data)
    json_response = response.json()
    escalation_id = json_response.get("id", "")
    if response.ok:
        print("Escalation created successfully.")
        return escalation_id
    
    else:
        # Failed to create escalation
        print("Failed to create escalation.")

        print("Response text:", response.text)
        return False



def suppress_alerts(alertid: str, unique_id: str, token: str):
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "description": "close a ticket"
    }
    response = requests.post(
        f"https://{pod_id}/api/v2/tenants/{unique_id}/alerts/{alertid}/actions/suppress",
        headers=headers,
        json=data
    )
    if response.status_code == 200:
        print("Alert supressed successfully.")
        return True
    else:

        print("Response text:", response.text)
        return False


def find_acknowledged_alerts(token: str, unique_id: str):
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "objectType": "alert",
        "filterCriteria": "status = 'Acknowledged' AND status != 'Ticketed'",
    }
    response = requests.post(
        f"https://{pod_id}/opsql/api/v3/tenants/{unique_id}/queries",
        headers=headers,
        json=data
    )
    try:
        response_dict = response.json()
        alert_id = response_dict["results"][0]["id"]
        if alert_id:
            print("Acknowledged Alert ID found.")
            return alert_id
        else:
            print("Alert ID not found in the JSON response.")
            return False
    except json.JSONDecodeError:
        print("error decoding:", response.text)
        
def create_incident(alertid: str, unique_id: str, token: str):
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        
        "alertId": f"{alertid}",
        "description": "automated incident created",
        "subject": "Automated incident",
    }
    response = requests.post(
        f"https://{pod_id}/api/v2/tenants/{unique_id}/incidents",
        headers=headers,
        json=data
    )
    if response.status_code == 200:
        print("Incident created successfully.")
        return True
        
    else:
        print("Failed to create incident.")
        print("Response text:", response.text)
        return False
    

def heal_alerts(unique_id: str, token: str):
   
    healed_count = 0
    while healed_count < 5:  # Heal 5 alerts
        alertid = find_alertid(token=creation_token, unique_id=unique_id)
        if alertid and heal_specific_alerts(alertid=alertid, unique_id=unique_id, token=creation_token):
            healed_count += 1
        time.sleep(1)


def create_group(token: str, unique_id: str):
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }

    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/userGroups"

    #now create user group with partner level roles..

    data = {
        "name": f"Service Desk Team{random.randint(1, 10000)}",
        "description": "Service Management Group",
        "roles": [
            {
                "name": "Client Administrator",
                "uniqueId": "ROLE-6f021736-651d-2ab6-7ca5-587dd2490c2c"
            }
        ]
    }

    response = requests.post(url, headers=headers, json=data) #calling post method from requests library
    if response.ok:
        # User group created successfully
        #get user groupid
        json_response = response.json()
        user_group_id = json_response.get("uniqueId", "")
        if user_group_id is not None: #if user group id is not none, print user group created successfully
            print("User group created successfully.")
            return user_group_id
        print("User group created successfully.")
    else:
        # Failed to create user group
        print("Failed to create user group.")
        print("Response text:", response.text)


def add_users_to_group(token: str, unique_id: str, group_id: str, userid1: str, userid2: str):
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    
    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/userGroups/{group_id}/users"
    
    data = [
        {"id": userid1},
        {"id": userid2}
    ]
    
    response = requests.post(url, headers=headers, json=data)

    if response.ok:
        print("Users added to group successfully.")
    else:
        print("Failed to add users to group.")
        print("Response text:", response.text)


def create_escalation(unique_id: str, token: str, aliceroster: str, johnroster: str, envname: str):
    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/escalations"
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "name": "Escalate certain unacknowledged Alerts",
        "description": "Test description",
        "resources": [
            {
                "name": f"{envname}",
                "id": f"{unique_id}",
                "type": "CLIENT"
            }
        ],
        "filterCriteria": {
            "matchingType": "ANY",
            "rules": [
                {
                    "isNativeAttribute": True,
                    "key": "Alert : state",
                    "operator": "MATCH",
                    "value": "Critical"
                }
            ]
        },
        "escalationType": "AUTOMATIC_UNTIL_ACKNOWLEDGED_CLOSED_SUPPRESSED",
        "escalations": [
            {
                "waitMins": 5,
                "priority": "Low",
                "repeatFrequency": 5,
                "notifyLimitCount": 2,
                "action": "NOTIFICATION",
                "recipients": [
                    {
                        "id": f"{johnroster}",
                        "name": "Johns Weekly Shift",
                        "type": "ROSTER"
                    },
                    {
                        "id": f"{aliceroster}",
                        "name": "Alice Weekly Shift",
                        "type": "ROSTER"
                    }
                ]
            }
        ]
    }
    
    response = requests.post(url, headers=headers, json=data)
    if response.ok:
        # Escalation created successfully
        print("Escalation created successfully.")
        json_response = response.json()
        escalation_id = json_response.get("id", "")
        return escalation_id
    else:
        # Failed to create escalation
        print("Failed to create escalation.")
        print("Response text:", response.text)
        return None

def alice_roster(token: str, unique_id: str, user_id: str, name: str): #this returns an id, then do separate check for current time and assign roster id based on that
    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/rosters"
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "name": "Alice Weekly Shift",
        "description": "Business hours - notify Alice",
        "timeZone": {
            "name": "America/Los_Angeles"
        },
        "shiftDetails": [
            {
                "name": "weekshift",
                "schedule": {
                    "type": "recurring",
                    "startDate": "2024-08-08T15:00:00+0000",
                    "startTime": "08:00:00",
                    "endTime": "18:00:00",
                    "endPattern": {
                        "type": "NEVER"
                    },
                    "pattern": {
                        "type": "weekly",
                        "weekDays": "Monday,Tuesday,Wednesday,Thursday,Friday",
                        "repeatFrequency": 1
                    }
                },
                "users": [
                    {
                        "loginName": f"{name}",
                        "id": f"{user_id}"
                    }
                ]
            }
        ]
    }

    
    response = requests.post(url, headers=headers, json=data)
    json_response = response.json()
    roster_id = json_response.get("id", "")
    if roster_id:
        print(f"Alice's roster created successfully:{roster_id}")

    else:
        print("Failed to create roster.")
        print("Response text:", response.text)
        return None
    return roster_id




def john_roster(token: str, unique_id: str, user_id: str, name: str): #this returns an id, then do separate check for current time and assign roster id based on that
    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/rosters"
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "name": "Johns Weekly Shift",
        "description": "Non-business hours - notify John",
        "timeZone": {
            "name": "America/Los_Angeles"
        },
        "shiftDetails": [
            {
                "name": "Second Shift",
                "schedule": {
                    "type": "recurring",
                    "startDate": "2024-08-08T15:00:00+0000",
                    "startTime": "18:00:00",
                    "endTime": "8:00:00",
                    "endPattern": {
                        "type": "NEVER"
                    },
                    "pattern": {
                        "type": "weekly",
                        "weekDays": "Monday,Tuesday,Wednesday,Thursday,Friday",
                        "repeatFrequency": 1
                    }
                },
                "users": [
                    {
                        "loginName": f"{name}",
                        "id": f"{user_id}"
                    }
                ]
            }
        ]
    }

    
    response = requests.post(url, headers=headers, json=data)
    json_response = response.json()
    roster_id = json_response.get("id", "")
    if roster_id:
        print(f"John's roster created successfully:{roster_id}")

    else:
        print("Failed to create roster.")
        print("Response text:", response.text)
        return None
    return roster_id

#acknowledge alerts
def find_unacknowledged_alerts(token: str, unique_id: str):
        headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
        data = {
        "objectType": "alert",
        "filterCriteria": "currentState = \"Critical\" AND status NOT IN (\"Acknowledged\")"
    }
        response = requests.post(
        f"https://{pod_id}/opsql/api/v3/tenants/{unique_id}/queries",
        headers=headers,
        json=data
    )
        try:
            response_dict = response.json()
            alert_id = response_dict["results"][0]["id"]
            if alert_id:
                print("Unacknowledged Alert ID found.")
                return alert_id
            else:
                print("Alert ID not found in the JSON response.")
                return None
        except json.JSONDecodeError:
            print("Error decoding JSON response")
            print("Response text:", response.text)
            return None
    


def acknowledge_alert(alertid: str, unique_id: str, token: str):


    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "description": "close a ticket"
    }
    response = requests.post(
        f"https://{pod_id}/api/v2/tenants/{unique_id}/alerts/{alertid}/actions/acknowledge",
        headers=headers,
        json=data
    )
    if response.status_code == 200:
        print("Alert acknowledged successfully.")
        return True
    else:
        print("Failed to acknowledge alert.")
        print("Response text:", response.text)
        return False


#create user, this comes with the shift

def create_user(token: str, unique_id: str, name: str, email: str):
    url = f"https://{pod_id}/api/v2/tenants/{unique_id}/users"
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    data = {
        "loginName": f"{name}",
        "firstName": f"{name}1",
        "password": "changeme",
        "lastName": "demo",
        "designation": "Lead",
        "address": "HYD",
        "city": "HYD",
        "state": "TL",
        "zip": "98102",
        "country": "INDIA",
        "email":f"{email}", # email stays the same 
        "altEmail": f"{email}",
        "mobileNumber": "408-425-7567",
        "timeZone": {
            "code": "GMT"
        },
        "userNotifications": [
            {
                "notifyType": "Alert Notification",
                "notifyMethod": "Email",
                "notifyInputType": "Primary Email",
                "notifyRecurringReport": False
            },
            {
                "notifyType": "Report Notification",
                "notifyMethod": "Email",
                "notifyInputType": "Alternate Email",
                "notifyRecurringReport": True
            }
        ],
        "roles": [
            {
                "name": "Client Administrator"
            }
        ],
        "userAccessTypes": ["NOTIFICATION_USER"],
        "userGroups": []
    }
    response = requests.post(url, headers=headers, json=data)
    json_response = response.json()
    user_id = json_response.get("id", "")
    if user_id:
        print(f"User created successfully: {user_id}")
    else:
        print("Failed to create user.")
        print("Response text:", response.text)
        return None
    return user_id


#create roster






#add users to group

#incident escalation

#
#still have to get alerts dump




#acknowledge, suppress, ticket manually, but should includes all of them
#regime one is combination of acknowledgement, alert notification escalation, intermittent tickets, pairs with post & heal
#need to update available patterns for each regime, based on what is being used before
#do checks somewhere else

#each regime matches with a specific pattern, can only be called once
# this is generic all in one regime, create more basic regimes in future
#if this is active or has been called then regime two cannot be called



#2 nested dicts
#     
        



# Global nested dictionary to hold escalation information



def regime_1(token: str, unique_id: str):
    global escalation_information
    global active_regimes
    global job_registry

    # Ensure the unique_id is valid and in active environments
    if unique_id not in active_environments:
        raise Exception("Error: Unique id not found in active environments")
    
    
    
    #cmdf
    #need to change job lock option on main streams

    
    #check for active stream?
    #convert envname to proper
    #now just debugging and packaging

    # Check if regime_2 is already active to avoid conflicts
    if active_regimes[unique_id].get('regime_2', False):
        raise Exception("Error: Cannot start regime one if regime two is active. Use reset regime to stop regime two")

    # Check if regime_1 is already active for this unique_id
    if active_regimes[unique_id].get('regime_1', False):
        raise Exception("Error: Regime one is already active for this unique_id")

    # Initial setup for regime_1
    var = random.randint(1, 100000)
    john = f"John{var}"
    alice = f"Alice{var}"

    # Create users
    alice_id = create_user(token=token, unique_id=unique_id, name=alice, email=primary_email)
    john_id = create_user(token=token, unique_id=unique_id, name=john, email=secondary_email)
    envname = active_environments[unique_id]
    

    # Create rosters
    john_roster_id = john_roster(token=token, unique_id=unique_id, user_id=john_id, name=john)
    alice_roster_id = alice_roster(token=token, unique_id=unique_id, user_id=alice_id, name=alice)
    #must define env name using active regimes maybe
    escalation_id = create_escalation(
        unique_id=unique_id,
        token=token,
        aliceroster=alice_roster_id,
        johnroster=john_roster_id,
        envname=envname
    )

    # Store escalation information for regime_1
    escalation_information[unique_id] = {
        'users': {
            'alice': alice_id,
            'john': john_id
        },
        'rosters': {
            'alice_roster': alice_roster_id,
            'john_roster': john_roster_id
        },
        'escalation': escalation_id,
        'regime_1': True
    }

    # Define the periodic task
    def periodic_task():
        # Acknowledge alerts
        acknowledged_count = 0
        while acknowledged_count < 4:
            alertid = find_unacknowledged_alerts(token=token, unique_id=unique_id)
            if alertid and acknowledge_alert(alertid=alertid, unique_id=unique_id, token=token):
                acknowledged_count += 1

        # Create incidents
        incident_count = 0
        while incident_count < 2:
            alertid = find_acknowledged_alerts(token=token, unique_id=unique_id)
            if alertid and create_incident(alertid=alertid, unique_id=unique_id, token=token):
                incident_count += 1

        # Heal alerts
        healed_count = 0
        while healed_count < 3:
            alertid = find_alertid(token=token, unique_id=unique_id)
            if alertid and heal_specific_alerts(alertid=alertid, unique_id=unique_id, token=token):
                healed_count += 1

        # Suppress alerts
        suppressed_count = 0
        while suppressed_count < 2:
            alertid = find_alertid(token=token, unique_id=unique_id)
            if alertid and suppress_alerts(alertid=alertid, unique_id=unique_id):
                suppressed_count += 1

    # Set up the scheduler with a unique job ID
    scheduler = BackgroundScheduler()
    job_id = f"{unique_id}-regime_1-{random.randint(1000, 9999)}"
    scheduler.add_job(periodic_task, 'interval', minutes=3, id=job_id)
    scheduler.start()

    # Store the job and scheduler details in job_registry
    job_registry[(unique_id, 'regime_1')] = {"scheduler": scheduler, "job_id": job_id}

    # Set regime_1 as active for this unique_id
    active_regimes[unique_id]['regime_1'] = True


#must somehow clarify that only after reset is called that regime one is turned to false
#update regime four
        
        
        #2 tickets
        
        
        #can only be used if alert stream is of type post and heal
        
        
        
        
        
        
        #




#escalation policies, auto ticket if hasnt been acknolwedged within 5 minutes, but if it gets healed remove that ticket
#notify escalation, notifies if critical ticket hasnt been acknowledged within 5 minutes


#this one just creates the an alert escalation policy, does nothing more
#must map accordingly, can just use streams that have active patterns
#if no active patterns, then no regimes
#can only have one regime per client, must be able to start/pause/resume regimes?? may not be possible

#incident escalation policy

#this one heals and supresses
#same logic as above




#right now everything is compatible with everything
    
   
    
    
    
    

def regime_2(unique_id: str, token: str): #just feed envname, not super important
    global escalation_information
    global active_regimes
    global job_registry
    envname = active_environments[unique_id]

    # Ensure the unique_id exists in active_environments
    if unique_id not in active_environments:
        raise Exception("Error: Unique id not found in active environments")

    # Check if regime_1 is active to prevent starting regime_2 if it's incompatible
    if active_regimes[unique_id]['regime_1']:
        raise Exception("Error: Cannot start regime two if regime one is active. Use reset regime to stop regime one")

    # Check if regime_2 is already active for this unique_id
    if active_regimes[unique_id]['regime_2']:
        raise Exception("Error: Regime two is already active for this unique_id")

    # Initial setup for regime_2
    var = random.randint(1, 100000)
    john = f"John{var}"
    alice = f"Alice{var}"

    alice_id = create_user(token=token, unique_id=unique_id, name=alice, email=primary_email)
    john_id = create_user(token=token, unique_id=unique_id, name=john, email=secondary_email)

    group_id = create_group(token=token, unique_id=unique_id)
    add_users_to_group(token=token, unique_id=unique_id, userid1=alice_id, group_id=group_id, userid2=john_id)

    roster_id = roster(token=token, unique_id=unique_id, group_id=group_id)
    esc_id = incident_escalation(unique_id=unique_id, token=token, roster=roster_id, envname=envname, groupid=group_id)

    # Store escalation information for regime_2
    escalation_information[unique_id] = {
        'users': {'alice': alice_id, 'john': john_id},
        'group': group_id,
        'roster': roster_id,
        'escalation': esc_id,
        'regime_2': True
    }

    # Define the periodic task
    def periodic_task():
        # Acknowledge alerts
        acknowledged_count = 0
        while acknowledged_count < 4:
            alertid = find_unacknowledged_alerts(token=token, unique_id=unique_id)
            if alertid and acknowledge_alert(alertid=alertid, unique_id=unique_id, token=token):
                acknowledged_count += 1
            time.sleep(1)

        # Create incidents
        incident_count = 0
        while incident_count < 2:
            alertid = find_acknowledged_alerts(token=token, unique_id=unique_id)
            if alertid and create_incident(alertid=alertid, unique_id=unique_id, token=token):
                incident_count += 1

        # Heal alerts
        healed_count = 0
        while healed_count < 3:
            alertid = find_alertid(token=token, unique_id=unique_id)
            if alertid and heal_specific_alerts(alertid=alertid, unique_id=unique_id, token=token):
                healed_count += 1

        # Suppress alerts
        suppressed_count = 0
        while suppressed_count < 2:
            alertid = find_alertid(token=token, unique_id=unique_id)
            if alertid and suppress_alerts(alertid=alertid, unique_id=unique_id):
                suppressed_count += 1

    # Set up the scheduler with a unique job ID
    scheduler = BackgroundScheduler()
    job_id = f"{unique_id}-regime_2-{random.randint(1000, 9999)}"
    scheduler.add_job(periodic_task, 'interval', minutes=3, id=job_id)
    scheduler.start()

    # Add job details to job_registry, allowing only one job for each (unique_id, regime_2)
    job_registry[(unique_id, 'regime_2')] = {"scheduler": scheduler, "job_id": job_id}

    # Set regime_2 as active
    active_regimes[unique_id]['regime_2'] = True

#this one only heals
#max of one type of regime for each regime
#add dictionary of valid pairings and check w stream before a regime is created for this value bfore tinitializeing a paring
#could find an easier way to perform pairings


def regime_3(token: str, unique_id: str): #why is envname not used here, need to store somewhere
    global active_regimes
    global job_registry

    # Verify that the unique_id is in active_environments and has active patterns
    if unique_id not in active_environments or not any(active_patterns[unique_id].values()):
        raise Exception("Either environment or pattern does not exist or regime is not compatible")

    # Check if regime_3 is already active for this unique_id to prevent multiple instances
    if active_regimes[unique_id].get('regime_3', False):
        raise Exception("Error: Regime three is already active for this unique_id")

    # Define the job to heal alerts
    def heal_alerts_job():
        healed_count = 0
        while healed_count < 4:
            alertid = find_alertid(token=token, unique_id=unique_id)
            if alertid and heal_specific_alerts(alertid=alertid, unique_id=unique_id, token=token):
                healed_count += 1
            time.sleep(1)

    # Set up the scheduler with a unique job ID
    scheduler = BackgroundScheduler()
    job_id = f"{unique_id}-regime_3-{random.randint(1000, 9999)}"
    scheduler.add_job(heal_alerts_job, 'interval', minutes=3, id=job_id)
    scheduler.start()

    # Store the scheduler and job details in job_registry
    job_registry[(unique_id, 'regime_3')] = {"scheduler": scheduler, "job_id": job_id}

    # Mark regime_3 as active for this unique_id
    active_regimes[unique_id]['regime_3'] = True
    
#how to stop?
#must arrange 

#might have to edit above to kinda behave like patterns
#have to first check if environment is active and has an active pattern

    
    


#this resets the environment, deletes esclation policies, etc..
#it deletes users made as well for that environment

def regime_4(unique_id: str, token: str): #specify when to use this, give instructions and throw error if user does not reset before 
    #first check if environment is active and 
    #also have to check for all of these if there is an active stream
    global active_regimes
    #have to add job ids for each of these and figure out how to stop them
    
    
    if unique_id in active_environments and any(active_patterns[unique_id].values()):
        active_regimes[unique_id]['regime_4'] == True
        if active_regimes[unique_id]['regime_1'] == True: #users roster escalation
        
            escalation_del = escalation_information[unique_id]['escalation']
            john_del = escalation_information[unique_id]['rosters']['john_roster']
            alice_del = escalation_information[unique_id]['rosters']['alice_roster']
            user1_del = escalation_information[unique_id]['users']['alice']
            user2_del = escalation_information[unique_id]['users']['john']
            
            delete_escalation(escalation_del, unique_id= unique_id, token = creation_token)
            delete_user(user1_del, unique_id= unique_id, token = creation_token)
            delete_user(user2_del, unique_id= unique_id, token = creation_token)
            delete_roster(john_del, unique_id= unique_id, token= creation_token)
            delete_roster(alice_del, unique_id= unique_id, token = creation_token)
            
            
            healall_critical(token = creation_token, unique_id = unique_id)
            healall_warning(token = creation_token, unique_id = unique_id)
            
            active_regimes[unique_id]['regime_4'] == False
            
            
            
            
            
            #regimes are all compatible for now because it is all basic alerts
        elif active_regimes[unique_id]['regime_2'] == True: #users rosters group escalation
            #do not have to check because regime two and one are the only ones
            #then have to delete group as well or vice versa
            escalation_delete = escalation_information[unique_id]['escalation_id'] #will be populated accordingly, but must figure out how defaults work
            alice_delete = escalation_information[unique_id]['users']['alice']
            john_delete = escalation_information[unique_id]['users']['john']
            group_del = escalation_information[unique_id]['group']
            rostdel = escalation_information[unique_id]['roster']
            
            delete_escalation(escalation_delete, unique_id= unique_id, token= creation_token)
            delete_user(alice_delete, token= creation_token, unique_id= unique_id)
            delete_user(john_delete, unique_id= unique_id, token = creation_token)
            delete_group(group_del, unique_id= unique_id, token = creation_token)
            delete_roster(rostdel, unique_id= unique_id, token = creation_token)
            
            
            healall_critical(token = creation_token, unique_id= unique_id)
            healall_warning(token = creation_token, unique_id = unique_id)
            
            active_regimes[unique_id]['regime_4'] == False
            
            
                        
            
            
            
            
            #add heal all alerts
        
        else:
            #then because there are no escalation policies, just heal all of the alerts
            
            healall_critical(token = creation_token, unique_id = unique_id)
            healall_warning(token = creation_token, unique_id = unique_id)
            active_regimes[unique_id]['regime_4'] == False
            
        
        #so if both r false then just heal everything 
            
                
        
    
    
    
    
    
    
    #delete users using escalation information
    
    
    
  


    
  




def regime_5(token: str, unique_id: str):
    global active_regimes
    global job_registry

    # Check if the environment is active and there are active patterns
    if unique_id not in active_environments or not any(active_patterns[unique_id].values()):
        raise Exception("Invalid request: Either environment or pattern does not exist")  # HTTP 500 for invalid setup

    # Ensure only one instance of regime_5 is active for this unique_id
    if active_regimes[unique_id].get('regime_5', False):
        raise Exception("Error: Regime five is already active for this unique_id")

    # Define the job to create incidents
    def create_incidents_job():
        incident_count = 0
        while incident_count < 3:  # Creates up to 3 incidents
            alertid = find_acknowledged_alerts(token=token, unique_id=unique_id)
            if alertid and create_incident(alertid=alertid, unique_id=unique_id, token=token):
                incident_count += 1
            time.sleep(1)  # Sleep to avoid overwhelming the system

    # Set up the scheduler with a unique job ID
    scheduler = BackgroundScheduler()
    job_id = f"{unique_id}-regime_5-{random.randint(1000, 9999)}"
    scheduler.add_job(create_incidents_job, 'interval', minutes=3, id=job_id)
    scheduler.start()

    # Store job and scheduler details in job_registry
    job_registry[(unique_id, 'regime_5')] = {"scheduler": scheduler, "job_id": job_id}

    # Set regime_5 as active for this unique_id
    active_regimes[unique_id]['regime_5'] = True
    
        
    




#pause
#first checks if running
#if running then pause
#add to paused regimes



#resume
#check if in paused regimes
#if not in paused regimes then simply create new
#if in paused regimes do specific action to unpause
#regime 4 is separate, but needs to throw error for when it needs to be used
#must check if streams are done in the same manner, probably needs debugging
#change alerts pull


    
    
    
    
    
    
    
    
    
    



global regime_catalog
regime_catalog = [
    {
        "id": "1d9cfh12-34cd-jfsi-jklm-7d2c2cfe4f5a",
        "name": "Standard Regime(Notification)",
        "description": "Showcases escalation notification capabilities alongside basic alert management features"
    },
    {
        "id": "5h9cfe12-aofh-4j2a-1c7f-7d1c2cdjeiwa",
        "name": "Standard Regime(Incident Creation)",
        "description": "Showcases escalation incident creation capabilities alongside basic alert management features"
        
    },
    {
        "id": "8f9cfe12-gjfh-4j2a-1c8f-9b1c3cjjelro",
        "name": "Alert Healing",
        "description": "Showcases healing multiple critical alerts over a certain time period"
        
    },
    {
        "id": "6k9cfe12-aofh-4j2a-1c7f-7d1c2cdjeiwa",
        "name": "Reset",
        "description": "Deletes all users, groups,rosters, and escalation policies for the given client and heals all alerts"
        
    },
    {
        "id": "9f9cfe12-ajfh-5k2a-7dgf-7d1c2cdjeiwa",
        "name": "Ticket creation",
        "description": "Repeatedly creates tickets for critical alerts at a recurring interval"
        
    }
    
]



#just calls function 



#call function and thats it given the unique id
#separate handling for regime 4 and 1 and 2 coupling
 




#now it queries this and figures out what to call
#function is called and it starts scheduler
#this scheduler 





job_registry = {}

#this stops specific regime from continuing on
#if any function fails then simply 



#do everything you did for this but for the streams

#should set regime to false, but paused string to true
def pause_regime_job(unique_id: str, regime_name: str):
    job_key = (unique_id, regime_name)

    # Check if regime is active
    if active_regimes.get(unique_id, {}).get(regime_name, False):
        if job_key in job_registry:  # Check job registry for the job key
            # Retrieve the job and scheduler information
            scheduler_info = job_registry[job_key]
            scheduler = scheduler_info["scheduler"]
            job_id = scheduler_info["job_id"]

            # Pause the specific job
            scheduler.pause_job(job_id)

            # Update active_regimes to mark the regime as paused
            active_regimes[unique_id][f"{regime_name}_paused"] = True
            active_regimes[unique_id][regime_name] = False  # Mark regime as inactive

            return {"message": f"{regime_name} paused successfully", "unique_id": unique_id}
        else:
            raise Exception(f"{regime_name} job not found for the given unique_id")
    else:
        raise Exception(f"{regime_name} is not currently active for unique_id {unique_id}")




def resume_regime(unique_id: str, regime_name: str):
    job_key = (unique_id, regime_name)
    #stores based on regime, regime itself decides it

    
    if active_regimes.get(unique_id, {}).get(f"{regime_name}_paused", False):
        if job_key in job_registry:
            # Retrieve the scheduler and job ID
            scheduler_info = job_registry[job_key]
            scheduler = scheduler_info["scheduler"]
            job_id = scheduler_info["job_id"]

            
            scheduler.resume_job(job_id)

            # Update active_regimes to mark the regime as active
            active_regimes[unique_id][f"{regime_name}_paused"] = False
            active_regimes[unique_id][regime_name] = True

            return {"message": f"{regime_name} resumed successfully", "id": unique_id}
        else:
            raise Exception(f"Job for {regime_name} not found for the given unique_id")
    else:
        raise Exception(f"{regime_name} is not currently paused for unique_id {unique_id}")
    



regime_function = {
    '1d9cfh12-34cd-jfsi-jklm-7d2c2cfe4f5a': 'regime_1',
    "5h9cfe12-aofh-4j2a-1c7f-7d1c2cdjeiwa": "regime_2",
    "8f9cfe12-gjfh-4j2a-1c8f-9b1c3cjjelro": "regime_3",
    "6k9cfe12-aofh-4j2a-1c7f-7d1c2cdjeiwa": "regime_4",
    "9f9cfe12-ajfh-5k2a-7dgf-7d1c2cdjeiwa": "regime_5"
}


regime_action = {
    '1d9cfh12-34cd-jfsi-jklm-7d2c2cfe4f5a': regime_1,
    "5h9cfe12-aofh-4j2a-1c7f-7d1c2cdjeiwa": regime_2,
    "8f9cfe12-gjfh-4j2a-1c8f-9b1c3cjjelro": regime_3,
    "6k9cfe12-aofh-4j2a-1c7f-7d1c2cdjeiwa": regime_4,
    "9f9cfe12-ajfh-5k2a-7dgf-7d1c2cdjeiwa": regime_5
}








@app.get("/scen-gen/environments/{id}/regimes") #for now just list all regimes because they should work with all patterns
def get_regimes(id: str): 
    #no matter what return sthis
    return regime_catalog



class RegimeRequest(BaseModel):
    id: str #this is the id of specific regime in the environment they want to pause
    

@app.post("/scen-gen/environments/{uuid}/active-regimes")  # Starts or unpauses a regime
def post_regime(uuid: str, regime_request: RegimeRequest):
    regime_id = regime_request.id
    regime_name = regime_function[regime_id]
    
    if regime_id not in regime_function:
        raise HTTPException(status_code=500, detail="Regime function not found")
    
    if not any(active_patterns[unique_id].values()):
        raise HTTPException(status_code= 500, detail = f"No active patterns for this client") #might change later to check how many alerts currently exist for th
    #client, raise exception if otherwise 
    
    if uuid not in active_environments:
        raise HTTPException(status_code = 500, detail = f"No environment with the id {uuid}")
    #check for active streams
    
    if active_regimes[uuid].get(regime_id, False):
        raise HTTPException(status_code=500, detail=f"{regime_name} is already active")

    # Check if the regime ID is valid

    

    # Check if the regime is currently paused
    if active_regimes[uuid].get(f"{regime_name}_paused", False):
        try:
            # Call the resume_regime function to unpause the regime
            result = resume_regime(uuid, regime_name)
            #need to make sure this is actually able to unpause that specific regime
            #when any regime is caled, it should add that scheduled job so all it needs is the above
            return {result}  # Return the result from resume_regime
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e)) #might have to change to detail not found later on
        

    # Check if the regime is already active


    # Retrieve and call the function associated with the regime
    functiontocall = regime_action[regime_id]
    
    try:
        functiontocall(token = creation_token, unique_id = uuid) #this needs to have appropriate values, needs to take envname from request and use that in rest of code
        
        active_regimes[uuid][regime_name] = True  # Mark the regime as active
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to start regime: {str(e)}")
    

    # Return the ID as confirmation of success
    return {"id": regime_id}


    

    
    

#go through rest then debug, define and comment through
#understand how job id works
        
        
        
        
        
        





class PauseRegimeRequest(BaseModel):
    id: str
    
@app.post("/scen-gen/environments/{uuid}/paused-regimes")  # Pauses a regime
def pause_regime(uuid: str, regime_request: PauseRegimeRequest):
    regime_id = regime_request.id
    regime_name = regime_function[regime_id]

    
    if active_regimes.get(uuid, {}).get(f"{regime_name}_paused", False): #does all checks
        raise HTTPException(status_code=400, detail=f"Regime {regime_name} is already paused")

    #this needs to use regime name
    if not active_regimes.get(uuid, {}).get(regime_name, False):
        raise HTTPException(status_code=400, detail=f"Regime {regime_name} is not currently active")

    # Translate the regime ID and UUID to a job key and attempt to pause
    try:
        result = pause_regime_job(uuid, regime_name)
        return result  # Return the result from pause_regime_job
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    

#does not need to see a list of
    
    
    
    
    
    
    
    
        
        
        
#if paused, then it is still true, throw error if user tries to start same thing, because it is alr running
#have to fix this properly

def stop_regime(unique_id: str, regime_name: str):
    job_key = (unique_id, regime_name)
    
    if regime_name == "regime_4":
        return {"message": "Exiting function because regime_4 does not require stopping", "unique_id": unique_id}
    
    
    
        
    
    # Check if the regime is active and exists in job registry
    if active_regimes.get(unique_id, {}).get(regime_name, False):
        if job_key in job_registry:
            # Retrieve scheduler and job ID from job registry
            scheduler_info = job_registry[job_key]
            scheduler = scheduler_info["scheduler"]
            job_id = scheduler_info["job_id"]

            # Stop the specific job and scheduler
            scheduler.remove_job(job_id)
            scheduler.shutdown()
            
            # Update active_regimes to mark regime as inactive
            active_regimes[unique_id][regime_name] = False
            # Remove job from job_registry
            del job_registry[job_key]

            return {"message": f"{regime_name} stopped successfully", "unique_id": unique_id}
        else:
            raise Exception(f"{regime_name} job not found for the given unique_id")
    else:
        raise Exception(f"{regime_name} is not currently active for unique_id {unique_id}")
#this stops the regime entirely, switches regime to false and paused to false



class StopRegimeRequest(BaseModel): #regime id
    id: str


#this needs to be using the correct ids
@app.delete("/scen-gen/environments/{uuid}/active-regimes") #uuid is the environment id
def delete(uuid: str, request: StopRegimeRequest):
    regime_id = request.id
    regime_name = regime_function[regime_id]
    #conver regime id to proper other id

    try:
        # Call the stop_regime function to stop the specified regime job id
        result = stop_regime(uuid, regime_name)
        
        # Ensure the paused status is cleared from active_regimes
        active_regimes[uuid][regime_name] = False
        if f"{regime_name}_paused" in active_regimes[uuid]:
            active_regimes[uuid][f"{regime_name}_paused"] = False  # Set paused to False if it exists

        return result  # Return the result from stop_regime
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    
  





if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=12000)