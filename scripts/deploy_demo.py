"""Deploy only the interactive demo Lambda and its narrow dashboard permissions."""
import argparse
import json
import time
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import boto3
from src.config.settings import get_settings
from src.config.aws_client import _aws_credentials

def deploy(image_uri):
    s=get_settings()
    session=boto3.Session(region_name=s.aws_region,**_aws_credentials(s))
    iam=session.client('iam');lc=session.client('lambda')
    account=session.client('sts').get_caller_identity()['Account']
    name='finpulse-interactive-demo';role_name='finpulse-demo-lambda-role'
    arn=f'arn:aws:lambda:{s.aws_region}:{account}:function:{name}'
    bucket=f'arn:aws:s3:::{s.s3_bucket}'
    trust={'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':'lambda.amazonaws.com'},'Action':'sts:AssumeRole'}]}
    tags=[{'Key':'Project','Value':'FinPulse'},{'Key':'Purpose','Value':'InteractiveDemo'}]
    try:
        role=iam.get_role(RoleName=role_name)['Role']
        if {t['Key']:t['Value'] for t in role.get('Tags',[])}.get('Purpose')!='InteractiveDemo':
            raise RuntimeError('Inspect the existing role before reusing its name')
    except iam.exceptions.NoSuchEntityException:
        role=iam.create_role(RoleName=role_name,AssumeRolePolicyDocument=json.dumps(trust),Tags=tags)['Role']
    execution={'Version':'2012-10-17','Statement':[
        {'Effect':'Allow','Action':'s3:ListBucket','Resource':bucket},
        {'Effect':'Allow','Action':['s3:GetObject','s3:PutObject','s3:DeleteObject'],'Resource':bucket+'/demo-interactive/*'},
        {'Effect':'Allow','Action':['logs:CreateLogGroup','logs:CreateLogStream','logs:PutLogEvents'],
         'Resource':f'arn:aws:logs:{s.aws_region}:{account}:log-group:/aws/lambda/{name}:*'}]}
    iam.put_role_policy(RoleName=role_name,PolicyName='DemoNamespaceOnly',PolicyDocument=json.dumps(execution))
    env={'Variables':{'S3_BUCKET':s.s3_bucket}}
    command={'Command':['src.demo.handler.handler']}
    try:
        existing=lc.get_function(FunctionName=name)
        if existing.get('Tags',{}).get('Purpose')!='InteractiveDemo':raise RuntimeError('Existing Lambda is not owned by this demo deployment')
    except lc.exceptions.ResourceNotFoundException:
        for attempt in range(6):
            try:
                lc.create_function(FunctionName=name,Role=role['Arn'],PackageType='Image',Code={'ImageUri':image_uri},
                    Timeout=300,MemorySize=2048,Architectures=['x86_64'],Environment=env,ImageConfig=command,
                    Description='Interactive synthetic demo; isolated Bronze and checkpoint; no scheduler',
                    Tags={t['Key']:t['Value'] for t in tags})
                break
            except lc.exceptions.InvalidParameterValueException as error:
                if 'cannot be assumed' not in str(error) or attempt==5:raise
                time.sleep(5)
        lc.get_waiter('function_active_v2').wait(FunctionName=name,WaiterConfig={'Delay':5,'MaxAttempts':60})
    else:
        lc.update_function_code(FunctionName=name,ImageUri=image_uri)
        lc.get_waiter('function_updated_v2').wait(FunctionName=name,WaiterConfig={'Delay':5,'MaxAttempts':60})
        lc.update_function_configuration(FunctionName=name,Role=role['Arn'],Environment=env,ImageConfig=command)
        lc.get_waiter('function_updated_v2').wait(FunctionName=name,WaiterConfig={'Delay':5,'MaxAttempts':60})
    outputs=[bucket+'/demo-interactive/*/'+layer+'/*' for layer in ['bronze','silver','gold','quarantine']]
    outputs.append(bucket+'/demo-interactive/*/state/state.json')
    dashboard={'Version':'2012-10-17','Statement':[
        {'Effect':'Allow','Action':'s3:ListBucket','Resource':bucket},
        {'Effect':'Allow','Action':'s3:GetObject','Resource':outputs},
        {'Effect':'Allow','Action':'lambda:InvokeFunction','Resource':arn}]}
    iam.put_user_policy(UserName='finpulse-dashboard-reader',PolicyName='FinPulseInteractiveDemo',PolicyDocument=json.dumps(dashboard))
    print(json.dumps({'function':name,'state':lc.get_function_configuration(FunctionName=name)['State'],
        'image':image_uri,'demo_prefix':'demo-interactive/','scheduled':False}))

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--image-uri',required=True)
    deploy(parser.parse_args().image_uri)
