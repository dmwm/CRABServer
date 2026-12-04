# we need \$ in some strings, sorry pylint !
# pylint: disable=anomalous-backslash-in-string
"""
BEWARE: MUST KEEP THIS COMPATIBLE WITH PYTHON 2.7
"""

import os

commonBashFunctions = """#!/bin/bash
# a few utility functions for submission and check scripts
# NOTE: this will be executed inside another shell script, so bash functions must
# always end with 'return' and never do 'exit 1' which would abruptly exit the shell
# including the calling script
#
# exit status meaning:
# 0: OK   1: FAIL   2: TRY AGAIN LATER

function checkStatus {
  # check that taskName has reached targetStatus and writes statusLog.txt
  # if target = SUBMITTED, accepts status COMPLETED or FAILED as well
  # if target = COMPLETED or COMPFAIL and status is SUBMITTED, ask for retry after delay
  # target = COMPFAIL means that both COMPLETED and FAILED are accepted
  # Fail test if command fails or status is not good
  local taskName="$1"
  local targetStatus="$2"
  
  if [ $Verbose -ge 1 ]; then
    echo "look for status: $targetStatus"
  fi

  # temporarily unset "exit on error" if any so to properly catch exit status and act on it
  exitStatus=$(
    set +e
    crab status --task ${taskName} --instance=REST_Instance --proxy=$PROXY  >  statusLog.txt 2>&1
    echo $?
  )
  if [ $exitStatus -ne 0 ]; then
    echo "crab status command failed:"
    cat statusLog.txt
    echo "====  ABORT"
    return 1
  fi
  workDir=$(grep "CRAB project directory" statusLog.txt | awk '{print $NF}')
  [ $Verbose -ge 1 ] && grep  "Status on the CRAB server" statusLog.txt  # print relevant line from log
  statusOnServer=$(grep  "Status on the CRAB server" statusLog.txt | awk '{print $NF}')
  case $statusOnServer in
    SUBMITFAILED | SUBMITREFUSED)
      # fail immediately on failed submission
      cat statusLog.txt; return 1 ;;  
    SUBMITTED)
      [ $Verbose -ge 1 ] && echo "All OK. Go on with test" ;;
    *)
      [ $Verbose -ge 1 ] && echo "Need to wait"; return 2 ;;
  esac
  
  # if task was submitted, check status on condor side
  
  local isSub=0
  local isRunning=0
  local isDone=0
  local isFailed=0
  
  [ $Verbose -ge 1 ] && grep -E "bootstrap|Status on the scheduler" statusLog.txt  # print log relevant lines
  grep -q "bootstrap" statusLog.txt 2>&1 && isSub=1  # waiting for bootstrap
  grep -q "Status on the scheduler:.*SUBMITTED" statusLog.txt 2>&1 && isSub=1
  grep -q "Status on the scheduler:.*RUNNING" statusLog.txt 2>&1 && isRunning=1
  grep -q "Status on the scheduler:.*COMPLETED" statusLog.txt 2>&1 && isDone=1
  grep -q "Status on the scheduler:.*FAILED" statusLog.txt 2>&1 && isFailed=1

  case $targetStatus in
    NONE)
      # no check is needed
      ;;
    SUBMITTED)
      # any of SUBMITTED or RUNNING or COMPLETED or FAILED are OK
      [ ${isSub} -eq 0 ] && [ ${isDone} -eq 0 ] && [ ${isRunning} -eq 0 ] && [ ${isFailed} -eq 0 ] && return 1
      ;;
    COMPLETED)
      ( [ ${isSub} -eq 1 ] || [ ${isRunning} -eq 1 ] ) && return 2  # ask for a check later on
      [ ${isDone} -eq 0 ] && return 1
      ;;
    COMPFAIL)
      ( [ ${isSub} -eq 1 ] || [ ${isRunning} -eq 1 ] ) && return 2  # ask for a check later on
      [ ${isDone} -eq 0 ] && [ ${isFailed} -eq 0 ] && return 1
  esac
  return 0
}

function lookFor {
  # looks for string in file. Fail test if not found
  local string="$1"
  local file="$2"
  [ $Verbose -ge 1 ] && echo "look for string \'$1\' in file $2"
  found="True"
  grep -q "${string}" ${file} || found="False"
  if  [ $found == "True" ]; then
    [ $Verbose -ge 1 ] && echo "OK"
    return 0
  else
    echo "==> TEST FAILED: string \'${string}\' not found in file ${file}"
    return 1
  fi
}

function lookInTarFor {
  # looks for file in tarball. Fail test if not found
  local file="$1"
  local tarball="$2"
  [ $Verbose -ge 1 ] && echo "look for file \'$1\' in tarball $2"
  found="True"
  tar tf ${tarball} | grep -q ${file} || found="False"
  if  [ $found == "True" ]; then
    [ $Verbose -ge 1 ] && echo "OK"
    return 0
  else
    echo "==> TEST FAILED: file \'${file}\' not found in tarball ${tarball}"
    return 1
  fi
}

function checkLumisInMask {
  # check that a lumi JSON written by crab report (e.g. results/processedLumis.json, format
  # {"run": [[firstLumi, lastLumi], ...]}) is not empty and every run:lumi in it is inside mask.
  # Fail test otherwise. mask can be:
  #   inline JSON in same format      e.g. '{"1": [[1,10],[20,25]]}'
  #   path or https URL of such JSON  e.g. a certification (golden) JSON
  #   a run range                     e.g. '273150-273300,273410-273420'
  local lumisFile="$1"
  local mask="$2"
  [ $Verbose -ge 1 ] && echo "check that lumis in $lumisFile are inside mask $mask"
  if [ ! -f "${lumisFile}" ]; then
    echo "==> TEST FAILED: file ${lumisFile} not found"
    return 1
  fi
  python3 - "${lumisFile}" "${mask}" <<'EOF' || return 1
import json, os, sys
lumisFile, mask = sys.argv[1], sys.argv[2]
with open(lumisFile) as fd:
    lumis = json.load(fd)
lumiMask = None
runRanges = []
if mask.strip().startswith('{'):
    lumiMask = json.loads(mask)
elif mask.startswith('http'):
    from urllib.request import urlopen
    lumiMask = json.loads(urlopen(mask, timeout=120).read().decode('utf-8'))
elif os.path.isfile(mask):
    with open(mask) as fd:
        lumiMask = json.load(fd)
else:
    for item in mask.replace(' ', '').split(','):
        first, _, last = item.partition('-')
        runRanges.append((int(first), int(last or first)))
def inMask(run, lumi):
    if lumiMask is None:
        return any(first <= int(run) <= last for first, last in runRanges)
    return any(int(first) <= lumi <= int(last) for first, last in lumiMask.get(str(run), []))
nLumis = 0
outside = []
for run, ranges in lumis.items():
    for first, last in ranges:
        for lumi in range(int(first), int(last) + 1):
            nLumis += 1
            if not inMask(run, lumi):
                outside.append('%s:%d' % (run, lumi))
if nLumis == 0:
    print('==> TEST FAILED: no lumis found in %s' % lumisFile)
    sys.exit(1)
if outside:
    print('==> TEST FAILED: %d of %d lumis in %s are outside mask: %s' %
          (len(outside), nLumis, lumisFile, ', '.join(outside[:20])))
    sys.exit(1)
print('OK: all %d lumis in %s are inside mask' % (nLumis, lumisFile))
EOF
  return 0
}

function crabCommand() {
  # execute crab command and write commandLog.txt
  # Fails test if command exit code is non 0
  local cmd="$1"
  local params="$2"
  # it is a bit tricky to capture crab command exit status w/o exiting due to
  # set -eou pipefail because crab get* prints something to stdout in spite of redirection
  # Temporarily unset set -e if set using trick from ref: https://superuser.com/a/1458830
  oldopt=$-
  set +e
  crab $cmd $params > commandLog.txt 2>&1
  exitCode=$?
  set -$oldopt || true  # add true for extra-safety in case the set fails after setting -e (e.g. interactive test)
  if [ $exitCode -ne 0 ]; then
    echo "==> TEST FAILED: crab $cmd FAILED"
    cat commandLog.txt
    return 1
  else
    return 0
  fi
}
"""

standardConfig = """
# a simple configuration which is customized for each test
#
import time
import os
from WMCore.Configuration import Configuration
from CRABClient.UserUtilities import getUsername

config = Configuration()

config.section_('General')
config.General.instance = 'REST_Instance'
config.General.workArea = os.getenv('WORK_DIR', os.getcwd())
config.General.requestName = REQUESTNAME

config.section_('JobType')
config.JobType.pluginName = 'Analysis'
config.JobType.psetName = 'PSET.py'
config.JobType.maxJobRuntimeMin = 60

config.section_('Data')
config.Data.inputDataset = os.getenv('inputDataset','/GenericTTbar/HC-CMSSW_9_2_6_91X_mcRun1_realistic_v2-v2/AODSIM')
config.Data.splitting = 'LumiBased'
config.Data.unitsPerJob = 1
config.Data.totalUnits = 1
config.Data.publication = False
config.Data.outputDatasetTag = 'CrabAutoTest_' + config.General.requestName

config.section_('User')

config.section_('Site')
config.Site.storageSite = 'T2_CH_CERN'

config.section_('Debug')
config.Debug.scheddName = "crab3@vocms059.cern.ch"

"""

psetFileContent = """
# a minimal PSET for quick execution
import FWCore.ParameterSet.Config as cms

process = cms.Process('NoSplit')
process.source = cms.Source("PoolSource", fileNames = cms.untracked.vstring('root://cms-xrd-global.cern.ch///store/mc/HC/GenericTTbar/AODSIM/CMSSW_9_2_6_91X_mcRun1_realistic_v2-v2/00000/8ADD04E5-1776-E711-A1BA-FA163E6741E0.root'))
process.maxEvents = cms.untracked.PSet(input = cms.untracked.int32(10))
process.options = cms.untracked.PSet(wantSummary = cms.untracked.bool(True))
process.output = cms.OutputModule("PoolOutputModule",
    outputCommands = cms.untracked.vstring("drop *", "keep recoTracks_globalMuons_*_*"),
    fileName = cms.untracked.string('output.root'),
)
process.out = cms.EndPath(process.output)
"""

simpleScriptExe = """#!/bin/bash
echo "============ SB CMSRUN starting =================" >> My_output.txt
echo "====== arg checking: \$1 = $1" >> My_output.txt
echo "====== arg checking: \$2 = $2" >> My_output.txt
echo "====== arg checking: \$3 = $3" >> My_output.txt

cmsRun -j FrameworkJobReport.xml PSet.py
ExeExit=$?
echo "============ SB CMSRUN finished =================" >> My_output.txt
echo "============ SB CMSRUN exit code was: $ExeExit ==" >> My_output.txt
echo "============ SB ALL DONE  =======================" >> My_output.txt
cat My_output.txt
"""

if not os.getenv('REST_Instance'):
    print("Please set REST_Instance env.var. before running")
    exit(1)

restInstance = os.getenv('REST_Instance', 'test2')
commonBashFunctions = commonBashFunctions.replace('REST_Instance', restInstance)
standardConfig = standardConfig.replace('REST_Instance', restInstance)

def writePset():
    with open('PSET.py', 'w', encoding='utf-8') as fp:
        fp.write(psetFileContent)
    return

def writePset8cores():
    newLine = "\nprocess.options.numberOfThreads = cms.untracked.uint32(8)\n"
    existingLine = None
    for line in psetFileContent.split('\n'):
        if line.startswith('process.options'):
            existingLine = line
            break
    if existingLine:
        pset8c = psetFileContent.replace(existingLine, existingLine+newLine)
    with open('PSET-8cores.py', 'w', encoding='utf-8') as fp:
        fp.write(pset8c)
    return

def writeScriptExe():
    with open('SIMPLE-SCRIPT.sh', 'w', encoding='utf-8') as fp:
        fp.write(simpleScriptExe)
    os.chmod('SIMPLE-SCRIPT.sh', 0o744)  # script needs to be executable
    return

LUMI_MASK_FOR_MC = '{"1": [[1,10],[20,25]]}'

def writeLumiMask():
    with open('lumiMask.json', 'w', encoding='utf-8') as fp:
        fp.write(LUMI_MASK_FOR_MC)
    return

def changeInConf(configuration=None, paramName=None, paramValue=None, configSection=None):
    """
    changes (or add if absent) one line in the configuration to set paramName to paramValue
    if paramValue=='REMOVE' it removes an existing line with that parameter instead
    """
    newParamLine = 'config.%s.%s = %s\n' % (configSection, paramName, paramValue)
    # is this param already present in the configuration ?
    if paramName in configuration:
        # override:
        for line in configuration.split('\n'):
            if paramName in line:
                existingLine = line
                break
        if paramValue == 'REMOVE':
            configuration = configuration.replace(existingLine, '')
        else:
            configuration = configuration.replace(existingLine, newParamLine)
    else:
        # add below section header
        cfgSectionHeader = "config.section_('%s')\n" % configSection
        newCfgLines = cfgSectionHeader + newParamLine
        configuration = configuration.replace(cfgSectionHeader, newCfgLines)
    return configuration

def writeConfigFile(testName=None, listOfDicts=None):
    """
    write the configuration file for test testName by applying the list of changes
    indicated in listOfDicts. Each dict indicates section/paramName/paramValue for
    a param change wrt to the standard config.
    """
    conf = standardConfig
    for d in listOfDicts:
        param = d['param']
        value = d['value']
        section = d['section']
        conf = changeInConf(configuration=conf, paramName=param, paramValue=value, configSection=section)

    # also set the requestName (do it now to avoid confusing changeInConf)
    conf = conf.replace('REQUESTNAME', '"'+testName+'"')
    with open(testName + '.py', 'w', encoding='utf-8') as fp:
        fp.write(conf)
    return

def writeValidationScript(testName=None, validationScript=None):
    with open(testName + '-check.sh', 'w', encoding='utf-8') as fp:
        fp.write(commonBashFunctions)
        fp.write('taskName="$1"\n\n')
        fp.write(validationScript)
    return

def writeTestSubmitScript(testName=None, testSubmitScript=None):
    with open(testName + '-testSubmit.sh', 'w', encoding='utf-8') as fp:
        fp.write(commonBashFunctions)
        fp.write('workDir="$1"\n\n')
        fp.write(testSubmitScript)
    return
