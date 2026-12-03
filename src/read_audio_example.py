# Imports
# Standard Libraries
import datetime
from pathlib import Path
import subprocess

# Third-Party Packages
import ffmpeg
import numpy as np
import matplotlib.pyplot as plt


# Specify File
dir_path = Path("/Users/anthonyfong/Documents/Neuralynx")
#mxf_filename = dir_path.joinpath("SyncTest_SDI - 2_2025-09-04_11-51-29.897.mxf")
#mxf_filename = dir_path.joinpath("SyncTest_SDI - 2_2025-09-09_19-43-34.463.mxf")
mxf_filename = dir_path.joinpath("SyncTest_SDI - 3_2025-09-04_11-51-32.239.mxf")
#mxf_filename = dir_path.joinpath("SyncTest_SDI - 3_2025-09-09_19-43-36.802.mxf")

# Meta data
probe_info = ffmpeg.probe(mxf_filename)
for stream in probe_info["streams"]:
    if stream["codec_type"] == "audio":
        codec_name = stream['codec_name']
        sample_rate = int(stream['sample_rate'])
        channels = int(stream['channels'])
        break

print(f"Audio codec: {codec_name}")
print(f"Sample rate: {sample_rate} Hz")
print(f"Channels: {channels}")

# Create an FFmpeg process to decode the audio
process = ffmpeg.input(mxf_filename).output('thing.wav')

# Read the raw audio data from stdout
out_bytes, err_bytes = process.communicate()

# Convert the raw bytes to a NumPy array
audio_data = np.frombuffer(out_bytes, dtype=np.int16)

# Start Timecode
cmd_timecode = [
    "ffprobe", "-v", "quiet",
    "-show_entries", "format_tags=timecode",
    "-of", "default=nw=1",
    mxf_filename.as_posix()
]
timecode_output = subprocess.check_output(cmd_timecode).decode().strip()
timecode = timecode_output.split('=')[1]
print("Start time:", timecode)
hh, mm, ss, ff = map(int, timecode.split(":"))
file_start_time = datetime.datetime(2025, 9, 4, hh, mm, ss, microsecond=int(float(ff)/50 *1000000))
file_start_timestamp = file_start_time.timestamp() - (7 * 3600) * 2 # Change to Account for time zone difference

# Set time range
start_timestamp = 1756986727.4 # Unix timestamp Approximately before clap (11:52:02)
end_timestamp = 1756986727.5  # Unix timestamp Approximately after clap (11:52:03)
# start_timestamp = 1757447043.0
# end_timestamp = 1757447043.1
first_index =  int((start_timestamp - file_start_timestamp) * sample_rate)
last_index = int((end_timestamp - file_start_timestamp) * sample_rate)
time_array = np.linspace(start_timestamp, end_timestamp, (last_index - first_index))

# Plot
plt.plot(time_array, audio_data[first_index:last_index], label='Audio in mV')  # 0-based indexing
plt.xlabel('Time (s)')
plt.ylabel(f'Signal Amplitude (mV)')
plt.title('Audio in mV')
plt.legend()
plt.show()

