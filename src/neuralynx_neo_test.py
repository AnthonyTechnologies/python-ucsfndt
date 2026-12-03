# Imports
# Standard Libraries
from pathlib import Path

# Third-Party Packages
from neo.io import NeuralynxIO
import numpy as np
import matplotlib.pyplot as plt


# Specify File Directory
parent_path = Path("/Users/anthonyfong/Documents/Neuralynx/EC338_B8/")
data_path = parent_path.joinpath("2025-09-15_13-31-58")

# Get channel file names to import
csc_files = tuple(data_path.glob("*.ncs"))
ncs_file_names = sorted((p.name for p in csc_files if "BNC" not in p.name))
# ncs_file_names = sorted((p.name for p in csc_files if "BNC" in p.name))

# Open IO Reader Object
neuralynx_reader = NeuralynxIO(dirname=data_path, include_filenames=ncs_file_names, keep_original_times=True)

print("Read Neuralynx Data")
neuralynx_block = neuralynx_reader.read()[0]


print("Read Neuralynx Data")
neuralynx_block = neuralynx_reader.read()[0]

print("\nGet Segments/Packets")
segment_data = []
segment_times = []
segment_starts = []
segment_sampling_rates = []
for segment in neuralynx_block.segments:
    signals = segment.analogsignals[0]
    segment_data.append(signals)
    segment_times.append(signals.times)
    segment_starts.append(segment.t_start)
    segment_sampling_rates.append(signals.sampling_rate)
units = str(signals.units).lstrip("1234567890. ")

print("\nCombining Packets")
data = np.array(np.concatenate(segment_data, axis=0))  # An extra cast is needed because concatenate does not cast here
times = np.concatenate(segment_times, axis=0)
start_times = np.array(segment_starts)

print("\nValidating Sample Rate")
sampling_rates = np.array(segment_sampling_rates)
unique_sampling_rates = np.unique(sampling_rates)
sample_rate_validity = len(unique_sampling_rates) == 1
sample_rate = unique_sampling_rates[0]
print(sample_rate_validity)

print("\nValidating Sample Times")
tolerance = 0.000000001  # Nanosecond
sample_period = 1/unique_sampling_rates[0]
delta_times = np.ediff1d(times)
period_deviations = delta_times - sample_period
sample_time_validity = period_deviations <= tolerance
all_sample_times_validity = np.all(sample_time_validity)

end_times = np.fromiter((s + (d.shape[0] / sample_rate) for d, s in zip(segment_data, start_times)), dtype="f8")
gaps = start_times[1:] - end_times[:-1]
start_times_validity = period_deviations <= tolerance
all_start_times_validity = np.all(sample_time_validity)

extra_time = ((data.shape[0]/ sample_rate) - float(times[-1] - times[0]))
extra_samples = extra_time * sample_rate

print(all_sample_times_validity)
if not all_sample_times_validity:
    invalid_locations = np.where(period_deviations > sample_period)[0]
    invalid_set = set(invalid_locations)
    index = -1
    packet_border_indices = set((index:=(index + d.shape[0])) for d in segment_data)
    invalid_deltas = period_deviations[invalid_locations]
    dropped_samples = invalid_deltas/sample_period
    print(f"Invalid Sample Times: {len(invalid_set)}")
    print(f"Invalid Packet Borders: {len(invalid_set & packet_border_indices)}")
    print(f"Invalid Sample Times not Borders: {len(invalid_set - packet_border_indices)}")
    print(f"Total Dropped Samples: {float(dropped_samples.sum())} samples")
    print(f"Largest Gap: {float(dropped_samples.max())} samples")

print("\nPlotting Data")
plt.figure(figsize=(12, 6))
last_index = int(sample_rate)  # Only first 1 second
num_channels = 5
offset = np.arange(num_channels) * 1000  # Vertical spacing between channels
for ch in range(num_channels):
    plt.plot(times[:last_index], data[:last_index, ch] + offset[ch], label=f'Channel {ch + 1}')

plt.xlabel('Time (s)')
plt.ylabel(f'Channel Signals (Stacked {units}) ')
plt.title('Neuralynx Signal Data (First 1 Second)')
plt.legend()
plt.show()

print("\nPlot The BNC Photo Diode (Channel 322)")
plt.figure(figsize=(12, 6))
start_timestamp = 1756986727.0 # Unix timestamp Approximately before clap (11:52:02)
end_timestamp = 1756986728.0  # Unix timestamp Approximately after clap (11:52:03)
first_index = int(np.searchsorted(times, start_timestamp))
last_index = int(np.searchsorted(times, end_timestamp))
plt.plot(times[first_index:last_index], data[first_index:last_index, 321], label='BNC Photo Diode (Channel 304)')  # 0-based indexing
plt.xlabel('Time (s)')
plt.ylabel(f'Signal Amplitude ({units})')
plt.title('Neuralynx Signal Data - BNC Photo Diode (Channel 304)')
plt.legend()
plt.show()
