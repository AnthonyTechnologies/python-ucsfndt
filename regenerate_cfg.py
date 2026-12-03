
def generate_csc_block(channel_number):
    board_num = ((channel_number - 1) // 32) + 1
    prefix = ""
    if (channel_number - 1) % 32 == 0 and channel_number > 1:
        prefix = f"%referenceCode = %referenceCodeBoard_{board_num}\n"
    return f'''
{prefix}%acqEntName = "CSC{channel_number}"
%currentADChannel += 1
-CreateCscAcqEnt %acqEntName %subSystemName
-SetChannelNumber %acqEntName %currentADChannel
-SetAcqEntReference %acqEntName %referenceCode
-SetSubSamplingInterleave %acqEntName %sampleInterleave
-SetDspHighCutFilterEnabled %acqEntName %dspHighCut
-SetDspHighCutFrequency %acqEntName %dspHighFreq
-SetDspLowCutFilterEnabled %acqEntName %dspLowCut
-SetDspLowCutFrequency %acqEntName %dspLowFreq
'''

def generate_plot_command(channel_number):
    return f'-AddPlot %timeWindowName "CSC{channel_number}"'

def main():
    # Read the header from the backup file
    with open("/Users/anthonyfong/Documents/Neuralynx/Base Configs/Base_512_CSC.cfg.bak", 'r') as f:
        lines = f.readlines()

    header = []
    for line in lines:
        if line.startswith("# CSC CREATION #"):
            break
        header.append(line)

    # Update header
    header[0] = "# Base_512_CSC.cfg\n"
    header[1] = "# This the configuration file for 512 Continuously Sampled Channels.\n"

    # Start the creation section
    new_content = header
    new_content.append("# CSC CREATION #\n")
    new_content.append("%referenceCode = %referenceCodeBoard_1\n")

    # Generate 512 CSCs
    # The first one is special:
    new_content.append('%acqEntName = "CSC1"\n')
    new_content.append('%currentADChannel = %startHardwareChannel\n')
    new_content.append('-CreateCscAcqEnt %acqEntName %subSystemName\n')
    new_content.append('-SetChannelNumber %acqEntName %currentADChannel\n')
    new_content.append('-SetAcqEntReference %acqEntName %referenceCode\n')
    new_content.append('-SetSubSamplingInterleave %acqEntName %sampleInterleave\n')
    new_content.append('-SetDspHighCutFilterEnabled %acqEntName %dspHighCut\n')
    new_content.append('-SetDspHighCutFrequency %acqEntName %dspHighFreq\n')
    new_content.append('-SetDspLowCutFilterEnabled %acqEntName %dspLowCut\n')
    new_content.append('-SetDspLowCutFrequency %acqEntName %dspLowFreq\n')

    # Remaining 511
    for i in range(2, 513):
        new_content.append(generate_csc_block(i))

    new_content.append("\n######## TIME WINDOW CREATION\n")

    # Add plots
    for i in range(1, 513):
        new_content.append(generate_plot_command(i) + "\n")

    with open("/Users/anthonyfong/Documents/Neuralynx/Base Configs/Base_512_CSC.cfg", 'w') as f:
        f.writelines(new_content)

if __name__ == "__main__":
    main()
